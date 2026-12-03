package jobspec

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/classad"
)

func mustParse(t *testing.T, ad string) *Spec {
	t.Helper()
	a, err := classad.Parse(ad)
	if err != nil {
		t.Fatal(err)
	}
	s, err := Parse(a)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestParse(t *testing.T) {
	s := mustParse(t, `[
		Cmd = "/home/u/job/run.sh"; Iwd = "/home/u/job"; gridtype = "tapis";
		Arguments = "a 'b c'"; Environment = "X=1";
		In = "in.txt"; Out = "out.txt"; Err = "/home/u/job/out.txt";
		TransferInput = "data.csv,/abs/lib/,https://example.org/f.tgz";
		TransferOutput = "result.dat, sub/deep.txt";
		TransferOutputRemaps = "result.dat=renamed.dat";
		RequestMemory = 2048; NodeNumber = 2; SMPGranularity = 8; BatchRuntime = 3601;
		Queue = "normal"; BatchProject = "TG-123";
		TapisAppId = "custom-app"; TapisExecSystemId = "frontera"
	]`)
	if s.Executable != "run.sh" || s.Stdin != ".htcondor_stdin" || s.Stdout != StdoutName || s.Stderr != StdoutName {
		t.Fatalf("%+v", s)
	}
	wantIn := []Input{
		{Local: "/home/u/job/run.sh", Remote: "run.sh"},
		{Local: "/home/u/job/in.txt", Remote: ".htcondor_stdin"},
		{Local: "/home/u/job/data.csv", Remote: "data.csv"},
		{Local: "/abs/lib", Remote: ".", Contents: true},
		{URL: "https://example.org/f.tgz", Remote: "f.tgz"},
	}
	if len(s.Inputs) != len(wantIn) {
		t.Fatalf("inputs %+v", s.Inputs)
	}
	for i := range wantIn {
		if s.Inputs[i] != wantIn[i] {
			t.Errorf("input %d: %+v want %+v", i, s.Inputs[i], wantIn[i])
		}
	}
	wantOut := []Output{
		{Remote: StdoutName, Local: "/home/u/job/out.txt"},
		{Remote: "result.dat", Local: "/home/u/job/renamed.dat"},
		{Remote: "sub/deep.txt", Local: "/home/u/job/deep.txt"},
	}
	if len(s.Outputs) != len(wantOut) {
		t.Fatalf("outputs %+v", s.Outputs)
	}
	for i := range wantOut {
		if s.Outputs[i] != wantOut[i] {
			t.Errorf("output %d: %+v want %+v", i, s.Outputs[i], wantOut[i])
		}
	}
	if s.MemoryMB != 2048 || s.Nodes != 1 || s.CoresPerNode != 8 || s.MaxMinutes != 61 ||
		s.Queue != "normal" || s.Project != "TG-123" || s.AppID != "custom-app" || s.ExecSystemID != "frontera" {
		t.Fatalf("%+v", s)
	}
}

func TestParseRejects(t *testing.T) {
	for _, ad := range []string{
		`[Cmd = "/bin/x"]`,
		`[Iwd = "/x"]`,
		`[Cmd = "/bin/x"; Iwd = "/x"; TransferOutput = "../escape"]`,
		`[Cmd = "/bin/x"; Iwd = "/x"; TransferOutput = "/etc/passwd"]`,
		`[Cmd = "/bin/x"; Iwd = "/x"; TapisSetupFrom = "../systems"]`,
		`[Cmd = "/bin/x"; Iwd = "/x"; TapisSetupRoot = "scratch/alice"]`,
		`[Cmd = "/bin/x"; Iwd = "/x"; TapisJobType = "INTERACTIVE"]`,
	} {
		a, _ := classad.Parse(ad)
		if _, err := Parse(a); err == nil {
			t.Errorf("accepted %s", ad)
		}
	}
}

func TestJobType(t *testing.T) {
	for ad, fork := range map[string]bool{
		`[Cmd = "/bin/x"; Iwd = "/x"]`:                         false,
		`[Cmd = "/bin/x"; Iwd = "/x"; TapisJobType = "BATCH"]`: false,
		`[Cmd = "/bin/x"; Iwd = "/x"; TapisJobType = "FORK"]`:  true,
		`[Cmd = "/bin/x"; Iwd = "/x"; TapisJobType = " fork"]`: true,
	} {
		if s := mustParse(t, ad); s.Fork != fork {
			t.Errorf("%s: Fork = %v", ad, s.Fork)
		}
	}
}

func TestSetupAttributes(t *testing.T) {
	s := mustParse(t, `[Cmd = "/bin/x"; Iwd = "/x"; TapisSetupFrom = "stampede3-tapis"; TapisSetupRoot = " /scratch/0001/alice "]`)
	if s.SetupFrom != "stampede3-tapis" || s.SetupRoot != "/scratch/0001/alice" {
		t.Fatalf("%+v", s)
	}
}

func TestWrapperRuns(t *testing.T) {
	dir := t.TempDir()
	s := mustParse(t, `[
		Cmd = "/x/job.sh"; Iwd = "/x"; Out = "o"; Err = "e";
		Arguments = "'it''s' '$HOME' 'a b' ';rm'"; Environment = "GREETING='hi there'";
		In = "/x/in"
	]`)
	if err := os.WriteFile(filepath.Join(dir, "job.sh"),
		[]byte("#!/bin/sh\nfor a in \"$@\"; do echo \"[$a]\"; done\necho \"$GREETING\"\ncat\necho oops >&2\nexit 3\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".htcondor_stdin"), []byte("from stdin\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	w, err := s.Wrapper()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, WrapperName), []byte(w), 0o755); err != nil {
		t.Fatal(err)
	}
	// Run from elsewhere: the wrapper must cd to its own directory.
	cmd := exec.Command("/bin/sh", filepath.Join(dir, WrapperName))
	cmd.Dir = t.TempDir()
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("wrapper failed: %v %s\n%s", err, out, w)
	}
	got, _ := os.ReadFile(filepath.Join(dir, StdoutName))
	want := "[it's]\n[$HOME]\n[a b]\n[;rm]\nhi there\nfrom stdin\n"
	if string(got) != want {
		t.Fatalf("stdout %q want %q\n%s", got, want, w)
	}
	errOut, _ := os.ReadFile(filepath.Join(dir, StderrName))
	if string(errOut) != "oops\n" {
		t.Fatalf("stderr %q", errOut)
	}
	rc, _ := os.ReadFile(filepath.Join(dir, ExitStatusName))
	if strings.TrimSpace(string(rc)) != "3" {
		t.Fatalf("exit status %q", rc)
	}
}

func TestWrapperOddEnvNames(t *testing.T) {
	dir := t.TempDir()
	s := mustParse(t, `[Cmd = "/usr/bin/env"; StageCmd = false; Iwd = "/x"; Out = "o";
		Environment = "A-B=1 'BASH_FUNC_module%%=() { echo hi; }' C=3"]`)
	w, err := s.Wrapper()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, WrapperName), []byte(w), 0o755); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("/bin/sh", filepath.Join(dir, WrapperName)).CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	got, _ := os.ReadFile(filepath.Join(dir, StdoutName))
	for _, want := range []string{"A-B=1\n", "BASH_FUNC_module%%=() { echo hi; }\n", "C=3\n"} {
		if !strings.Contains(string(got), want) {
			t.Errorf("env output lacks %q:\n%s", want, got)
		}
	}
	bad := mustParse(t, `[Cmd = "/x/a"; Iwd = "/x"; Environment = "-x=1"]`)
	if _, err := bad.Wrapper(); err == nil {
		t.Fatal("accepted -x")
	}
}

func TestAllOutputs(t *testing.T) {
	if s := mustParse(t, `[Cmd = "/x/a"; Iwd = "/x"]`); !s.AllOutputs {
		t.Error("no TransferOutput should mean all outputs")
	}
	if s := mustParse(t, `[Cmd = "/x/a"; Iwd = "/x"; TransferOutput = ""]`); s.AllOutputs {
		t.Error("empty TransferOutput should mean none")
	}
}

// request_cpus reaches the GAHP only as +remote_RequestCpus or through
// CERequirements; either sets the cores per node.
func TestRequestCpus(t *testing.T) {
	for _, tc := range []struct {
		ad   string
		want int64
	}{
		{`[Cmd = "/bin/true"; Iwd = "/x"; StageCmd = false]`, 0},
		{`[Cmd = "/bin/true"; Iwd = "/x"; StageCmd = false; RequestCpus = 48]`, 48},
		{`[Cmd = "/bin/true"; Iwd = "/x"; StageCmd = false; RequestCpus = 1.5]`, 2},
		{`[Cmd = "/bin/true"; Iwd = "/x"; StageCmd = false; CERequirements = RequestCpus == 16 && Queue == "skx"]`, 16},
		{`[Cmd = "/bin/true"; Iwd = "/x"; StageCmd = false; RequestCpus = 8; SMPGranularity = 4]`, 4},
	} {
		if s := mustParse(t, tc.ad); s.CoresPerNode != tc.want {
			t.Errorf("%s: cores per node %d, want %d", tc.ad, s.CoresPerNode, tc.want)
		}
	}
}

// Nodes and cores as the blahp reads them: HostNumber nodes, NodeNumber
// cores in all, SMPGranularity cores per node.
func TestNodesAndCores(t *testing.T) {
	for _, tc := range []struct {
		attrs        string
		nodes, cores int64
	}{
		{``, 0, 0},
		// An HTCondor-CE route, for a glidein with xcount = 48.
		{`NodeNumber = 48; SMPGranularity = 48`, 1, 48},
		{`NodeNumber = 96; SMPGranularity = 48`, 2, 48},
		{`HostNumber = 2; SMPGranularity = 48`, 2, 48},
		{`HostNumber = 2; NodeNumber = 96`, 2, 48},
		{`NodeNumber = 16`, 1, 16},
		{`HostNumber = 3`, 3, 0},
		{`HostNumber = 2; HostSMPSize = 56`, 2, 56},
		{`NodeNumber = 112; HostSMPSize = 56`, 2, 56},
	} {
		s := mustParse(t, `[Cmd = "/bin/true"; Iwd = "/x"; StageCmd = false; `+tc.attrs+`]`)
		if s.Nodes != tc.nodes || s.CoresPerNode != tc.cores {
			t.Errorf("%s: %d nodes x %d cores, want %d x %d", tc.attrs, s.Nodes, s.CoresPerNode, tc.nodes, tc.cores)
		}
	}
}

// Inputs only their owner can read stay that way on the execution system,
// whatever mode the upload gave them.
func TestPrivateInputs(t *testing.T) {
	ap := t.TempDir()
	write := func(name string, mode os.FileMode) {
		p := filepath.Join(ap, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(name), mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, mode); err != nil { // umask
			t.Fatal(err)
		}
	}
	write("token", 0o600)
	write("public", 0o644)
	write("d/secret", 0o600)
	write("d/open", 0o664)
	s := mustParse(t, `[Cmd = "/bin/true"; StageCmd = false; Iwd = "`+ap+`"; TransferInput = "token,public,d"]`)
	s.FindPrivateInputs()
	if got := strings.Join(s.PrivateInputs, ","); got != "token,d/secret" {
		t.Fatalf("PrivateInputs = %q", got)
	}

	// The job directory as an upload leaves it: every file 0644.
	job := t.TempDir()
	for _, name := range []string{"token", "public", "d/secret", "d/open"} {
		p := filepath.Join(job, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	w, err := s.Wrapper()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(job, WrapperName), []byte(w), 0o755); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("/bin/sh", filepath.Join(job, WrapperName)).CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	for name, want := range map[string]os.FileMode{"token": 0o600, "public": 0o644, "d/secret": 0o600, "d/open": 0o644} {
		st, err := os.Stat(filepath.Join(job, name))
		if err != nil {
			t.Fatal(err)
		}
		if st.Mode().Perm() != want {
			t.Errorf("%s: mode %o, want %o", name, st.Mode().Perm(), want)
		}
	}
}
