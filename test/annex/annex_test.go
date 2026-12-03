// Package annex_test runs annex/glidein.sh's configuration against an access
// point whose every authorization is by token identity, as docs/annex.md
// asks of an operator: the AP's own daemons are condor@ap.test, users are
// <name>@ap.test, and no ALLOW entry names a host. The glidein holds a user's
// token limited to READ, WRITE and ADVERTISE_STARTD, so it direct-attaches
// without DAEMON and the schedd restricts its slots to that user. It skips
// when HTCondor is not installed.
package annex_test

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bbockelm/tapis-gahp/internal/testenv"
)

const (
	domain    = "ap.test"
	owner     = "alice"
	stranger  = "bob"
	scheddKey = "annexap"
)

// ap is the access point: a collector and a schedd.
type ap struct {
	t       *testing.T
	dir     string
	config  string
	tokens  map[string]string // identity -> token directory
	port    int
	release string
	master  *exec.Cmd
	schedd  string // the schedd's Name, SCHEDD_NAME@<this host's name>
	glidein string // the glidein's log directory, once started
}

func releaseDir(t *testing.T) string {
	t.Helper()
	master, err := exec.LookPath("condor_master")
	if err != nil {
		t.Skip("condor_master not found in PATH")
	}
	for _, tool := range []string{"condor_token_create", "condor_submit", "condor_q", "condor_history", "condor_ping"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s not found in PATH", tool)
		}
	}
	master, err = filepath.EvalSymlinks(master)
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Dir(filepath.Dir(master))
}

// libexecDir is where HTCondor's helper programs are: a tarball or build
// keeps them in libexec, the Linux packages in libexec/condor.
func libexecDir(release string) string {
	if st, err := os.Stat(filepath.Join(release, "libexec", "condor")); err == nil && st.IsDir() {
		return filepath.Join(release, "libexec", "condor")
	}
	return filepath.Join(release, "libexec")
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// shortTempDir is a temporary directory with a short path: daemons put
// Unix sockets under it, and sun_path is about 100 bytes.
func shortTempDir(t *testing.T, prefix string) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", prefix)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func mkdirs(t *testing.T, root string, dirs ...string) {
	t.Helper()
	for _, d := range dirs {
		if err := os.MkdirAll(filepath.Join(root, d), 0o700); err != nil {
			t.Fatal(err)
		}
	}
}

func writeFile(t *testing.T, path, content string, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatal(err)
	}
}

// startMaster runs condor_master -f with config, in its own process
// group, stopped at cleanup.
func startMaster(t *testing.T, config string) *exec.Cmd {
	t.Helper()
	cmd := exec.Command("condor_master", "-f")
	cmd.Env = append(os.Environ(), "CONDOR_CONFIG="+config)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGQUIT)
		done := make(chan struct{})
		go func() { _ = cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(20 * time.Second):
		}
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	})
	return cmd
}

// reconfig has a master and its daemons re-read their configuration.
func reconfig(t *testing.T, master *exec.Cmd) {
	t.Helper()
	if err := master.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
}

func newAP(t *testing.T) *ap {
	t.Helper()
	a := &ap{t: t, dir: shortTempDir(t, "annex-ap-"), port: freePort(t), release: releaseDir(t), tokens: map[string]string{}}
	mkdirs(t, a.dir, "log", "spool", "execute", "lock", "passwords.d", "tokens")
	a.config = filepath.Join(a.dir, "condor_config")
	writeFile(t, a.config, fmt.Sprintf(`
RELEASE_DIR = %[1]s
LIBEXEC = %[6]s
LOCAL_DIR = %[2]s
LOG = $(LOCAL_DIR)/log
SPOOL = $(LOCAL_DIR)/spool
EXECUTE = $(LOCAL_DIR)/execute
LOCK = $(LOCAL_DIR)/lock
RUN = $(LOCAL_DIR)/lock
LOCAL_CONFIG_FILE = $(LOCAL_DIR)/condor_config.local
NETWORK_INTERFACE = 127.0.0.1
CONDOR_HOST = 127.0.0.1
COLLECTOR_HOST = 127.0.0.1:%[3]d
DAEMON_LIST = MASTER COLLECTOR SCHEDD
USE_SHARED_PORT = FALSE
SCHEDD_NAME = %[4]s
UID_DOMAIN = %[5]s
TRUST_DOMAIN = %[5]s
SCHEDD_INTERVAL = 5
# "Got DIRECT_ATTACH" is a D_FULLDEBUG line.
SCHEDD_DEBUG = D_FULLDEBUG

# Every client authenticates with a token, and every grant names an
# identity: the AP's daemons are condor@%[5]s, by the token in
# $(LOCAL_DIR)/tokens/condor; users are <name>@%[5]s.
SEC_PASSWORD_DIRECTORY = $(LOCAL_DIR)/passwords.d
SEC_TOKEN_DIRECTORY = $(LOCAL_DIR)/tokens/condor
SEC_DEFAULT_AUTHENTICATION = REQUIRED
SEC_DEFAULT_ENCRYPTION = REQUIRED
SEC_DEFAULT_INTEGRITY = REQUIRED
# As at many access points, READ is authenticated only when the client
# asks, and ALLOW_READ names identities, not networks.
SEC_READ_AUTHENTICATION = OPTIONAL
SEC_DEFAULT_AUTHENTICATION_METHODS = IDTOKENS
SEC_CLIENT_AUTHENTICATION_METHODS = IDTOKENS
ALLOW_READ = *@%[5]s
ALLOW_WRITE = *@%[5]s
ALLOW_DAEMON = condor@%[5]s
ALLOW_NEGOTIATOR = condor@%[5]s
ALLOW_ADMINISTRATOR = condor@%[5]s
ALLOW_OWNER = condor@%[5]s
ALLOW_CONFIG =
ALLOW_ADVERTISE_MASTER = condor@%[5]s
ALLOW_ADVERTISE_SCHEDD = condor@%[5]s
ALLOW_ADVERTISE_STARTD = condor@%[5]s

# docs/annex.md: users may advertise startds to the collector.
COLLECTOR.ALLOW_ADVERTISE_STARTD = $(ALLOW_ADVERTISE_STARTD) *@$(UID_DOMAIN)
`, a.release, a.dir, a.port, scheddKey, domain, libexecDir(a.release)), 0o644)
	writeFile(t, filepath.Join(a.dir, "condor_config.local"), "", 0o644)

	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(a.dir, "passwords.d", "POOL"), base64.StdEncoding.EncodeToString(key), 0o600)

	a.tokens["condor"] = a.mint("condor", "condor")
	a.tokens[owner] = a.mint(owner, owner)
	a.tokens[stranger] = a.mint(stranger, stranger)

	a.master = startMaster(t, a.config)
	a.waitFor("the schedd", func() bool {
		out, err := a.tool("condor", "condor_status", "-schedd", "-af", "Name")
		a.schedd = strings.TrimSpace(out)
		return err == nil && strings.HasPrefix(a.schedd, scheddKey+"@")
	})
	return a
}

// mint writes a token for name@ap.test, limited to authz when given,
// into a new directory under tokens/, and returns that directory.
func (a *ap) mint(dirName, name string, authz ...string) string {
	a.t.Helper()
	dir := filepath.Join(a.dir, "tokens", dirName)
	mkdirs(a.t, a.dir, filepath.Join("tokens", dirName))
	args := []string{"-identity", name + "@" + domain, "-key", "POOL", "-lifetime", "3600"}
	for _, z := range authz {
		args = append(args, "-authz", z)
	}
	cmd := exec.Command("condor_token_create", args...)
	cmd.Env = append(os.Environ(), "CONDOR_CONFIG="+a.config)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		a.t.Fatalf("condor_token_create %v: %v\n%s", args, err, stderr.String())
	}
	writeFile(a.t, filepath.Join(dir, "token"), stdout.String(), 0o600)
	return dir
}

// tool runs an HTCondor tool against the AP as one of the identities in
// a.tokens.
func (a *ap) tool(as string, args ...string) (string, error) {
	a.t.Helper()
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Dir = a.dir
	cmd.Env = append(os.Environ(), "CONDOR_CONFIG="+a.config, "_CONDOR_SEC_TOKEN_DIRECTORY="+a.tokens[as])
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func (a *ap) waitFor(what string, ok func() bool) {
	a.t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		if ok() {
			return
		}
		time.Sleep(time.Second)
	}
	a.t.Fatalf("timed out waiting for %s\n%s", what, a.logTail())
}

func (a *ap) logTail() string {
	var b strings.Builder
	logs := []string{filepath.Join(a.dir, "log", "SchedLog"), filepath.Join(a.dir, "log", "CollectorLog")}
	if a.glidein != "" {
		logs = append(logs, filepath.Join(a.glidein, "MasterLog"), filepath.Join(a.glidein, "StartLog"))
	}
	for _, path := range logs {
		data, _ := os.ReadFile(path)
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		if len(lines) > 40 {
			lines = lines[len(lines)-40:]
		}
		fmt.Fprintf(&b, "--- %s\n%s\n", path, strings.Join(lines, "\n"))
	}
	return b.String()
}

// setLocal replaces the AP's local configuration and reconfigures.
func (a *ap) setLocal(content string) {
	a.t.Helper()
	writeFile(a.t, filepath.Join(a.dir, "condor_config.local"), content, 0o644)
	reconfig(a.t, a.master)
}

// submit queues one job as user, which echoes a word, and returns its
// cluster id.
func (a *ap) submit(user string) string {
	a.t.Helper()
	sub := filepath.Join(a.dir, "job-"+user+".sub")
	// The executable is not transferred: macOS kills a copied system binary.
	writeFile(a.t, sub, fmt.Sprintf(`executable = /bin/echo
arguments = hello from %[1]s
transfer_executable = false
output = %[2]s/out-%[1]s.$(Cluster)
error = %[2]s/err-%[1]s.$(Cluster)
log = %[2]s/job.log
request_memory = 64
request_disk = 1024
should_transfer_files = YES
queue
`, user, a.dir), 0o644)
	out, err := a.tool(user, "condor_submit", "-terse", sub)
	if err != nil {
		a.t.Fatalf("condor_submit as %s: %v\n%s", user, err, out)
	}
	cluster, _, _ := strings.Cut(strings.TrimSpace(out), ".")
	return cluster
}

// starts is the number of times a job has started, from the queue or
// the history.
func (a *ap) starts(cluster string) int {
	a.t.Helper()
	for _, tool := range []string{"condor_q", "condor_history"} {
		out, err := a.tool("condor", tool, cluster, "-af", "NumJobStarts")
		if err != nil {
			a.t.Fatalf("%s: %v\n%s", tool, err, out)
		}
		v := strings.TrimSpace(out)
		if v == "" {
			continue
		}
		n := 0
		_, _ = fmt.Sscanf(v, "%d", &n)
		return n
	}
	return 0
}

// directAttaches counts the schedd's log lines for the glidein's
// DIRECT_ATTACH, and how many of them it took as from a daemon.
func (a *ap) directAttaches() (all, daemon int) {
	data, _ := os.ReadFile(filepath.Join(a.dir, "log", "SchedLog"))
	for _, line := range strings.Split(string(data), "\n") {
		if strings.Contains(line, "Got DIRECT_ATTACH") {
			all++
			if strings.Contains(line, "(daemon)") {
				daemon++
			}
		}
	}
	return all, daemon
}

// startGlidein writes the glidein's configuration with glidein.sh --dry-run and
// runs a condor_master on it. extra is one more configuration file.
func startGlidein(t *testing.T, a *ap, token, extra string) (*exec.Cmd, string) {
	t.Helper()
	dir := shortTempDir(t, "annex-ep-")
	local := filepath.Join(dir, "local")
	script := filepath.Join(testenv.ModuleRoot(), "annex", "glidein.sh")
	cmd := exec.Command("bash", script,
		"--schedd", a.schedd, "--pool", fmt.Sprintf("127.0.0.1:%d", a.port),
		"--owner", owner, "--token", filepath.Join(token, "token"),
		"--lifetime", "3600", "--cpus", "1", "--memory", "512", "--idle", "600",
		"--dry-run", local, "--tarball-url", "file:///unused")
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("glidein.sh --dry-run: %v\n%s", err, out)
	}
	mkdirs(t, local, "log", "execute", "spool", "lock")
	writeFile(t, filepath.Join(local, "config.d", "99-test"), extra, 0o644)
	config := filepath.Join(dir, "condor_config")
	// make-personal-from-tarball's part: where things are.
	writeFile(t, config, fmt.Sprintf(`
RELEASE_DIR = %s
LIBEXEC = %s
LOCAL_DIR = %s
LOG = $(LOCAL_DIR)/log
SPOOL = $(LOCAL_DIR)/spool
EXECUTE = $(LOCAL_DIR)/execute
LOCK = $(LOCAL_DIR)/lock
RUN = $(LOCAL_DIR)/lock
LOCAL_CONFIG_DIR = $(LOCAL_DIR)/config.d
NETWORK_INTERFACE = 127.0.0.1
`, a.release, libexecDir(a.release), local), 0o644)
	a.glidein = filepath.Join(local, "log")
	return startMaster(t, config), local
}

func TestGlideinOnATokenOnlyAccessPoint(t *testing.T) {
	a := newAP(t)

	// The glidein's token, as the site app asks the API server for it.
	glideinToken := a.mint("glidein", owner, "READ", "WRITE", "ADVERTISE_STARTD")
	a.tokens["glidein"] = glideinToken
	for _, c := range []struct {
		daemon, level string
		allowed       bool
	}{
		{"collector", "READ", true},
		{"collector", "ADVERTISE_STARTD", true},
		{"schedd", "WRITE", true},
		{"schedd", "DAEMON", false},
		{"collector", "DAEMON", false},
	} {
		args := []string{"condor_ping", "-type", c.daemon}
		if c.daemon == "schedd" {
			args = append(args, "-name", a.schedd)
		}
		out, err := a.tool("glidein", append(args, c.level)...)
		if (err == nil) != c.allowed {
			t.Fatalf("the glidein's token at the %s for %s: allowed=%v, want %v\n%s", c.daemon, c.level, err == nil, c.allowed, out)
		}
	}

	// Both of the glidein's own limits off: START admits anyone, so only
	// the schedd keeps bob's job off alice's slots.
	glidein, glideinLocal := startGlidein(t, a, glideinToken, "START = True\n")
	openStart := filepath.Join(glideinLocal, "config.d", "99-test")
	a.waitFor("the glidein to direct-attach", func() bool { n, _ := a.directAttaches(); return n > 0 })
	if _, daemon := a.directAttaches(); daemon > 0 {
		t.Fatalf("the schedd took the glidein's DIRECT_ATTACH as from a daemon\n%s", a.logTail())
	}

	bobs := a.submit(stranger)
	alices := a.submit(owner)
	a.waitFor("alice's job to run on the glidein", func() bool { return a.starts(alices) > 0 })
	a.waitFor("alice's output", func() bool {
		out, _ := os.ReadFile(filepath.Join(a.dir, "out-"+owner+"."+alices))
		return strings.Contains(string(out), "hello from alice")
	})
	// Give bob's job the same chances: several attach rounds.
	before, _ := a.directAttaches()
	a.waitFor("three more attach rounds", func() bool { n, _ := a.directAttaches(); return n >= before+3 })
	if n := a.starts(bobs); n != 0 {
		t.Fatalf("bob's job started %d time(s) on alice's glidein", n)
	}

	// The glidein's START alone, the schedd's check off: still not bob's.
	a.setLocal("DISABLE_DIRECT_ATTACH_IDENTITY_CHECK = true\n")
	writeFile(t, openStart, "", 0o644)
	reconfig(t, glidein)
	before, _ = a.directAttaches()
	a.waitFor("three more attach rounds", func() bool { n, _ := a.directAttaches(); return n >= before+3 })
	if n := a.starts(bobs); n != 0 {
		t.Fatalf("bob's job started %d time(s) past the glidein's START", n)
	}

	// Control: with neither limit, bob's job does run there, so the
	// waits above were long enough for it to have.
	writeFile(t, openStart, "START = True\n", 0o644)
	reconfig(t, glidein)
	a.waitFor("bob's job to run with both limits off", func() bool { return a.starts(bobs) > 0 })
}
