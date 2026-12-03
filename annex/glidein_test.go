// Package annex holds the annex glidein, glidein.sh; these tests check it
// without starting HTCondor.
package annex

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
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

// A node with NVIDIA devices offers its GPUs; others do not look.
func TestGlideinGPUs(t *testing.T) {
	devs := t.TempDir()
	glob := "TAPIS_ANNEX_NVIDIA_DEVICES=" + filepath.Join(devs, "nvidia[0-9]*")
	args := []string{"--schedd", "ap", "--pool", "cm", "--owner", "alice"}
	for _, f := range []string{"nvidiactl", "nvidia-uvm"} { // not GPUs
		if err := os.WriteFile(filepath.Join(devs, f), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	out, log, err := dryRun(t, []string{glob}, args...)
	if err != nil {
		t.Fatalf("%v\n%s", err, log)
	}
	if node := read(t, filepath.Join(out, "config.d", "30-annex-node")); strings.Contains(node, "GPUs") {
		t.Errorf("no GPU, but:\n%s", node)
	}

	if err := os.WriteFile(filepath.Join(devs, "nvidia0"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	out, log, err = dryRun(t, []string{glob}, args...)
	if err != nil {
		t.Fatalf("%v\n%s", err, log)
	}
	if node := read(t, filepath.Join(out, "config.d", "30-annex-node")); !strings.Contains(node, "use feature:GPUs\n") {
		t.Errorf("a GPU, but:\n%s", node)
	}
	if ccv, err := exec.LookPath("condor_config_val"); err == nil {
		cfg := filepath.Join(out, "condor_config")
		if err := os.WriteFile(cfg, []byte("LOCAL_DIR = "+out+"\nLOCAL_CONFIG_DIR = "+out+"/config.d\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(ccv, "-subsystem", "startd", "MACHINE_RESOURCE_INVENTORY_GPUs")
		cmd.Env = []string{"CONDOR_CONFIG=" + cfg, "PATH=" + os.Getenv("PATH")}
		got, _ := cmd.CombinedOutput()
		if !strings.Contains(string(got), "condor_gpu_discovery") {
			t.Errorf("HTCondor reads no GPU discovery from it: %s", got)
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

// The default tarball is checked against the release's sha256sum.txt,
// which names the versioned file the unversioned URL is an alias of.
func TestGlideinTarballChecksum(t *testing.T) {
	for _, tool := range []string{"curl", "sha256sum"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s not found", tool)
		}
	}
	// A tarball that passes the check and then fails, as it holds no
	// condor-* directory: what follows the check is not under test.
	tarball := tarGz(t, map[string]string{"empty/": ""})
	sum := sha256.Sum256(tarball)
	good := hex.EncodeToString(sum[:])
	const alias = "condor-x86_64_AlmaLinux9-stripped.tar.gz"

	for _, c := range []struct {
		name, sums, want string
	}{
		{"versioned name", "0000  condor-25.15.15-aarch64_AlmaLinux9-stripped.tar.gz\n" + good + "  condor-25.15.15-x86_64_AlmaLinux9-stripped.tar.gz\n", "holds no condor-* directory"},
		{"binary-mode name", good + " *" + alias + "\n", "holds no condor-* directory"},
		{"wrong sum", strings.Repeat("0", 64) + "  condor-25.15.15-x86_64_AlmaLinux9-stripped.tar.gz\n", "does not match its published SHA-256"},
		{"other platform only", good + "  condor-25.15.15-x86_64_AlmaLinux10-stripped.tar.gz\n", "lists no checksum for " + alias},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/sha256sum.txt":
					fmt.Fprint(w, c.sums)
				case "/" + alias:
					_, _ = w.Write(tarball)
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			dir := t.TempDir()
			tok := filepath.Join(dir, "idtoken")
			if err := os.WriteFile(tok, []byte("header.payload.signature\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			script, err := filepath.Abs("glidein.sh")
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command("bash", script, "--token", tok, "--schedd", "ap.example.edu", "--pool", "cm.example.edu",
				"--owner", "alice", "--tarball-url", srv.URL+"/"+alias)
			cmd.Dir = dir
			cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "TMPDIR=" + dir,
				"TAPIS_ANNEX_TARBALL_BASE=" + srv.URL + "/", "TAPIS_ANNEX_CACHE=" + filepath.Join(dir, "cache")}
			out, err := cmd.CombinedOutput()
			if err == nil || !strings.Contains(string(out), c.want) {
				t.Errorf("want a failure saying %q; got %v:\n%s", c.want, err, out)
			}
		})
	}
}

// tarGz is a gzipped tar of files: a name ending in / is a directory, a
// name under bin/ or sbin/ is executable.
func tarGz(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	names := make([]string, 0, len(files))
	for n := range files {
		names = append(names, n)
	}
	slices.Sort(names)
	for _, n := range names {
		h := &tar.Header{Name: n, Mode: 0o644, Size: int64(len(files[n])), Typeflag: tar.TypeReg}
		switch {
		case strings.HasSuffix(n, "/"):
			h.Typeflag, h.Mode, h.Size = tar.TypeDir, 0o755, 0
		case strings.Contains(n, "/bin/") || strings.Contains(n, "/sbin/"):
			h.Mode = 0o755
		}
		if err := tw.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(files[n])); err != nil && h.Size > 0 {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// The whole glidein, as the app launches it (--token idtoken, relative to
// the job's directory), with a stand-in HTCondor: the token reaches the
// configuration HTCondor runs from, and the glidein exits with the
// master's status.
func TestGlideinRunsHTCondor(t *testing.T) {
	for _, tool := range []string{"curl", "sha256sum"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s not found", tool)
		}
	}
	dir := t.TempDir()
	seen := filepath.Join(dir, "seen")
	tarball := tarGz(t, map[string]string{
		"condor-25.15.15-x86_64_AlmaLinux9-stripped/":     "",
		"condor-25.15.15-x86_64_AlmaLinux9-stripped/bin/": "",
		"condor-25.15.15-x86_64_AlmaLinux9-stripped/bin/make-personal-from-tarball": "#!/bin/sh\n" +
			"mkdir -p local/config.d local/tokens.d && echo personal > local/config.d/00-personal-condor\n",
		"condor-25.15.15-x86_64_AlmaLinux9-stripped/sbin/": "",
		// The master records what it was given and exits as told.
		"condor-25.15.15-x86_64_AlmaLinux9-stripped/sbin/condor_master": "#!/bin/sh\n" +
			"mkdir -p \"$SEEN\" && cp local/tokens.d/ap.idtoken \"$SEEN/token\" && ls local/config.d > \"$SEEN/config\" && exit 99\n",
		"condor-25.15.15-x86_64_AlmaLinux9-stripped/condor.sh": "PATH=$PWD/sbin:$PATH; export PATH\n",
	})
	sum := sha256.Sum256(tarball)
	const alias = "condor-x86_64_AlmaLinux9-stripped.tar.gz"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/sha256sum.txt":
			fmt.Fprintf(w, "%s  condor-25.15.15-x86_64_AlmaLinux9-stripped.tar.gz\n", hex.EncodeToString(sum[:]))
		case "/" + alias:
			_, _ = w.Write(tarball)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	job := filepath.Join(dir, "job")
	if err := os.MkdirAll(job, 0o755); err != nil {
		t.Fatal(err)
	}
	const token = "header.payload.signature\n"
	if err := os.WriteFile(filepath.Join(job, "idtoken"), []byte(token), 0o600); err != nil {
		t.Fatal(err)
	}
	script, err := filepath.Abs("glidein.sh")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("bash", script, "--token", "idtoken", "--schedd", "ap.example.edu", "--pool", "cm.example.edu",
		"--owner", "alice", "--lifetime", "3600", "--tarball-url", srv.URL+"/"+alias)
	cmd.Dir = job
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "TMPDIR=" + dir, "SEEN=" + seen,
		"TAPIS_ANNEX_TARBALL_BASE=" + srv.URL + "/", "TAPIS_ANNEX_CACHE=" + filepath.Join(dir, "cache")}
	// A process left behind holding the glidein's output open fails the
	// test rather than hanging it.
	cmd.WaitDelay = 10 * time.Second
	out, err := cmd.CombinedOutput()
	if errors.Is(err, exec.ErrWaitDelay) {
		t.Fatalf("glidein.sh exited but left a process holding its output open:\n%s", out)
	}
	if err != nil {
		t.Fatalf("glidein.sh: %v\n%s", err, out)
	}
	if got := read(t, filepath.Join(seen, "token")); got != token {
		t.Errorf("the master's token is %q, want %q", got, token)
	}
	config := read(t, filepath.Join(seen, "config"))
	if strings.Contains(config, "00-personal-condor") || !strings.Contains(config, "00-annex-glidein-base") {
		t.Errorf("the master's config.d:\n%s", config)
	}
	if !strings.Contains(string(out), "HTCondor exited with status 99") {
		t.Errorf("output:\n%s", out)
	}
	if _, err := os.Stat(filepath.Join(job, "glidein-logs.tar.gz")); err != nil {
		t.Errorf("no glidein-logs.tar.gz: %v", err)
	}
}
