// Package jobspec turns the gridmanager's BLAH_JOB_SUBMIT ad into a
// normalized description of what to stage, run and bring back, and renders
// the shell wrapper that runs the job on the execution system.
package jobspec

import (
	"fmt"
	"io/fs"
	"math"
	"net/url"
	"path"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/bbockelm/golang-gahp/blah"
)

// Remote names of the files the wrapper creates in the job directory.
const (
	WrapperName    = ".htcondor_job.sh"
	ExitStatusName = ".htcondor_exit_status"
	StdoutName     = "_condor_stdout"
	StderrName     = "_condor_stderr"
)

// Input is one file or directory to place in the remote job directory.
type Input struct {
	// Local is an absolute path on the access point, or empty for URL.
	Local string
	// URL is a remote source (http, https, tapis) Tapis fetches itself.
	URL string
	// Remote is the path relative to the job directory.
	Remote string
	// Contents is true when Local named a directory with a trailing
	// slash: its contents, not the directory, go to Remote.
	Contents bool
}

// Output is one file or directory to bring back.
type Output struct {
	Remote string // relative to the job directory
	Local  string // absolute path on the access point
}

// Spec is a normalized job.
type Spec struct {
	Iwd string

	// Executable is the remote path to run, relative to the job
	// directory when staged, absolute when StageCmd is false.
	Executable string
	Args       []string
	Env        []blah.EnvVar

	// Stdin/Stdout/Stderr are remote paths relative to the job directory,
	// or "/dev/null".
	Stdin, Stdout, Stderr string

	Inputs  []Input
	Outputs []Output
	// AllOutputs is set when the ad has no TransferOutput: like the
	// starter, bring back every new top-level file in the job directory.
	AllOutputs bool

	// Resources. Zero means "not requested".
	MemoryMB     int64
	Nodes        int64
	CoresPerNode int64
	GPUs         int64
	MaxMinutes   int64
	Queue        string
	Project      string
	ExtraArgs    string

	// Tapis overrides, from REMOTE_Tapis* job attributes (the gridmanager
	// strips the REMOTE_ prefix). Each overrides the GAHP's setting of the
	// same meaning, so one GAHP can serve many tenants, systems and
	// credentials (a GlideinWMS factory's entries).
	AppID, AppVersion, ExecSystemID string
	// BaseURL is the job's Tapis tenant (TapisBaseUrl).
	BaseURL string
	// StagingDir is where the job's directory goes on the execution
	// system (TapisStagingDir).
	StagingDir string
	// TokenFile is the job's own Tapis credential (TapisTokenFile): a
	// credential bundle or a bare access token.
	TokenFile string
	// CreddService and CreddHandle name the job's credential in the credd
	// (TapisCreddService, TapisCreddHandle), e.g. one per frontend.
	CreddService, CreddHandle string
	// SetupFrom and SetupRoot ask the GAHP to make the job owner's
	// execution system and runner app when they are missing, as
	// htcondor-tapis setup --from SetupFrom --root SetupRoot does
	// (TapisSetupFrom, TapisSetupRoot).
	SetupFrom, SetupRoot string
	// Fork runs the job on the system's host without the batch scheduler
	// (TapisJobType = "FORK"), as Tapis's FORK jobs do: a short command
	// on a login node, charged to no allocation.
	Fork bool

	// PrivateInputs are the remote paths of input files only their owner
	// can read on the access point (FindPrivateInputs). An upload to Tapis
	// does not keep permissions; the wrapper restores these before the
	// job starts, as HTCondor's file transfer would (a glidein's token,
	// for one, must not be readable by others).
	PrivateInputs []string

	// Ad is the original submit ad.
	Ad *classad.ClassAd
}

// Attributes are read from the submit ad, else from its CERequirements
// (blah.JobAttr), as the blahp's batch scripts read them.

func str(ad *classad.ClassAd, name string) string {
	s, _ := blah.JobString(ad, name)
	return s
}

func integer(ad *classad.ClassAd, name string) int64 {
	n, _ := blah.JobNumber(ad, name)
	return int64(math.Ceil(n))
}

func boolean(ad *classad.ClassAd, name string, def bool) bool {
	v, ok := blah.JobAttr(ad, name)
	if !ok {
		return def
	}
	if b, err := v.BoolValue(); err == nil {
		return b
	}
	return def
}

func isURL(s string) bool {
	u, err := url.Parse(s)
	return err == nil && u.Scheme != "" && u.Host != "" && strings.Contains(s, "://")
}

// cleanRemote validates a job-directory-relative path.
func cleanRemote(p string) (string, error) {
	c := path.Clean(p)
	if c == "." || path.IsAbs(c) || c == ".." || strings.HasPrefix(c, "../") {
		return "", fmt.Errorf("output path %q leaves the job directory", p)
	}
	return c, nil
}

// Parse builds a Spec from a BLAH_JOB_SUBMIT ad.
func Parse(ad *classad.ClassAd) (*Spec, error) {
	s := &Spec{Ad: ad}
	s.Iwd = str(ad, "Iwd")
	if s.Iwd == "" || !path.IsAbs(s.Iwd) {
		return nil, fmt.Errorf("submit ad needs an absolute Iwd, got %q", s.Iwd)
	}

	cmd := str(ad, "Cmd")
	if cmd == "" {
		return nil, blah.Errorf(7, "Cannot parse Cmd attribute in classad")
	}
	if boolean(ad, "StageCmd", true) {
		local := blah.Resolve(s.Iwd, cmd)
		s.Executable = path.Base(local)
		s.Inputs = append(s.Inputs, Input{Local: local, Remote: s.Executable})
	} else {
		s.Executable = cmd
	}

	var err error
	if s.Args, err = blah.Arguments(ad); err != nil {
		return nil, err
	}
	if s.Env, err = blah.Environment(ad); err != nil {
		return nil, err
	}

	s.Stdin = "/dev/null"
	if in := str(ad, "In"); in != "" && in != "/dev/null" {
		local := blah.Resolve(s.Iwd, in)
		s.Stdin = ".htcondor_stdin"
		s.Inputs = append(s.Inputs, Input{Local: local, Remote: s.Stdin})
	}
	s.Stdout, s.Stderr = "/dev/null", "/dev/null"
	if out := str(ad, "Out"); out != "" && out != "/dev/null" {
		s.Stdout = StdoutName
		s.Outputs = append(s.Outputs, Output{Remote: StdoutName, Local: blah.Resolve(s.Iwd, out)})
	}
	if e := str(ad, "Err"); e != "" && e != "/dev/null" {
		local := blah.Resolve(s.Iwd, e)
		if s.Stdout != "/dev/null" && local == s.Outputs[0].Local {
			s.Stderr = StdoutName // same file: merge, like the starter
		} else {
			s.Stderr = StderrName
			s.Outputs = append(s.Outputs, Output{Remote: StderrName, Local: local})
		}
	}

	seen := map[string]bool{}
	for _, in := range s.Inputs {
		seen[in.Remote] = true
	}
	for _, item := range blah.StringList(str(ad, "TransferInput")) {
		if isURL(item) {
			u, _ := url.Parse(item)
			remote := path.Base(u.Path)
			s.Inputs = append(s.Inputs, Input{URL: item, Remote: remote})
			continue
		}
		contents := strings.HasSuffix(item, "/")
		local := blah.Resolve(s.Iwd, strings.TrimRight(item, "/"))
		remote := path.Base(local)
		if contents {
			remote = "."
		}
		if !contents && seen[remote] {
			continue
		}
		seen[remote] = true
		s.Inputs = append(s.Inputs, Input{Local: local, Remote: remote, Contents: contents})
	}

	remaps := blah.Remaps(str(ad, "TransferOutputRemaps"))
	if _, ok := ad.Lookup("TransferOutput"); !ok {
		s.AllOutputs = true
	}
	for _, item := range blah.StringList(str(ad, "TransferOutput")) {
		remote, err := cleanRemote(item)
		if err != nil {
			return nil, err
		}
		// Like the starter, only the basename comes back unless remapped.
		local := path.Base(remote)
		if dst, ok := remaps[item]; ok {
			local = dst
		} else if dst, ok := remaps[local]; ok {
			local = dst
		}
		s.Outputs = append(s.Outputs, Output{Remote: remote, Local: blah.Resolve(s.Iwd, local)})
	}

	s.MemoryMB = integer(ad, "RequestMemory")
	// As the blahp reads them (its Slurm script: HostNumber is -N,
	// NodeNumber -n, SMPGranularity --ntasks-per-node): HostNumber is
	// nodes, NodeNumber is cores in all, SMPGranularity cores per node.
	// An HTCondor-CE route sets NodeNumber and SMPGranularity both to a
	// glidein's xcount, which is one node.
	hosts, tasks := integer(ad, "HostNumber"), integer(ad, "NodeNumber")
	s.CoresPerNode = integer(ad, "SMPGranularity")
	if s.CoresPerNode == 0 {
		s.CoresPerNode = integer(ad, "HostSMPSize")
	}
	if s.CoresPerNode == 0 && tasks > 0 {
		s.CoresPerNode = tasks
		if hosts > 0 {
			s.CoresPerNode = (tasks + hosts - 1) / hosts
		}
	}
	if s.CoresPerNode == 0 {
		// The gridmanager does not copy request_cpus into the submit ad;
		// it arrives as +remote_RequestCpus or through CERequirements.
		// Without it Tapis asks for one core per node.
		s.CoresPerNode = integer(ad, "RequestCpus")
	}
	s.Nodes = hosts
	if s.Nodes == 0 && tasks > 0 && s.CoresPerNode > 0 {
		s.Nodes = (tasks + s.CoresPerNode - 1) / s.CoresPerNode
	}
	s.GPUs = integer(ad, "GPUNumber")
	if rt := integer(ad, "BatchRuntime"); rt > 0 { // seconds
		s.MaxMinutes = (rt + 59) / 60
	}
	s.Queue = str(ad, "Queue")
	s.Project = str(ad, "BatchProject")
	s.ExtraArgs = str(ad, "BatchExtraSubmitArgs")
	s.AppID = str(ad, "TapisAppId")
	s.AppVersion = str(ad, "TapisAppVersion")
	s.ExecSystemID = str(ad, "TapisExecSystemId")
	s.TokenFile = str(ad, "TapisTokenFile")
	s.BaseURL = strings.TrimRight(str(ad, "TapisBaseUrl"), "/")
	s.StagingDir = str(ad, "TapisStagingDir")
	s.CreddService = str(ad, "TapisCreddService")
	s.CreddHandle = str(ad, "TapisCreddHandle")
	if s.TokenFile != "" && (s.CreddService != "" || s.CreddHandle != "") {
		return nil, fmt.Errorf("set TapisTokenFile or TapisCreddService/TapisCreddHandle, not both")
	}
	s.SetupFrom = strings.TrimSpace(str(ad, "TapisSetupFrom"))
	s.SetupRoot = strings.TrimSpace(str(ad, "TapisSetupRoot"))
	if s.SetupFrom != "" && !tapisID.MatchString(s.SetupFrom) {
		return nil, fmt.Errorf("TapisSetupFrom %q is not a Tapis system id", s.SetupFrom)
	}
	switch jt := strings.ToUpper(strings.TrimSpace(str(ad, "TapisJobType"))); jt {
	case "", "BATCH":
	case "FORK":
		s.Fork = true
	default:
		return nil, fmt.Errorf("TapisJobType %q is not BATCH or FORK", jt)
	}
	if s.SetupRoot != "" && (!path.IsAbs(s.SetupRoot) || strings.ContainsAny(s.SetupRoot, "\x00\n")) {
		return nil, fmt.Errorf("TapisSetupRoot must be an absolute path (your $SCRATCH), got %q", s.SetupRoot)
	}
	return s, nil
}

// tapisID is the shape of a Tapis system id.
var tapisID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

// shellQuote quotes s for POSIX sh.
func shellQuote(s string) string {
	if s != "" && strings.IndexFunc(s, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("-_./=:@%+,", r))
	}) < 0 {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// validEnvName accepts any name env(1) can set: HTCondor itself allows any
// name without '=', e.g. BASH_FUNC_module%% from getenv on Lmod systems.
func validEnvName(n string) bool {
	return n != "" && !strings.ContainsAny(n, "=\x00") && n[0] != '-'
}

// FindPrivateInputs walks the local inputs and records, in PrivateInputs,
// each file that group and others cannot read.
func (s *Spec) FindPrivateInputs() {
	s.PrivateInputs = nil
	for _, in := range s.Inputs {
		if in.Local == "" {
			continue
		}
		_ = filepath.WalkDir(in.Local, func(p string, d fs.DirEntry, err error) error {
			if err != nil || !d.Type().IsRegular() {
				return nil
			}
			info, err := d.Info()
			if err != nil || info.Mode().Perm()&0o044 != 0 {
				return nil
			}
			rel, err := filepath.Rel(in.Local, p)
			if err != nil {
				return nil
			}
			s.PrivateInputs = append(s.PrivateInputs, path.Join(in.Remote, filepath.ToSlash(rel)))
			return nil
		})
	}
}

// Wrapper renders the script that runs the job inside its job directory.
// It always exits 0 after recording the job's own exit status in
// ExitStatusName, so that the batch system's verdict reflects only whether
// the job could be run, and the job's exit code reaches HTCondor intact.
func (s *Spec) Wrapper() (string, error) {
	var b strings.Builder
	b.WriteString("#!/bin/sh\n# Generated by tapis_gahp. Runs one HTCondor job.\n")
	b.WriteString("cd \"$(dirname \"$0\")\" || exit 1\n")
	b.WriteString("rm -f " + ExitStatusName + "\n")
	for _, p := range s.PrivateInputs {
		fmt.Fprintf(&b, "chmod go-rwx %s 2>/dev/null\n", shellQuote("./"+p))
	}
	// The environment goes through env(1) rather than shell assignments,
	// so names that are not shell identifiers still reach the job.
	var cmd strings.Builder
	if len(s.Env) > 0 {
		cmd.WriteString("env")
		for _, e := range s.Env {
			if !validEnvName(e.Name) {
				return "", fmt.Errorf("invalid environment variable name %q", e.Name)
			}
			cmd.WriteString(" " + shellQuote(e.Name+"="+e.Value))
		}
		cmd.WriteString(" ")
	}
	exe := s.Executable
	if !path.IsAbs(exe) {
		exe = "./" + exe
		fmt.Fprintf(&b, "chmod u+x %s 2>/dev/null\n", shellQuote(exe))
	}
	cmd.WriteString(shellQuote(exe))
	for _, a := range s.Args {
		cmd.WriteString(" " + shellQuote(a))
	}
	b.WriteString(cmd.String())
	fmt.Fprintf(&b, " <%s >%s", shellQuote(s.Stdin), shellQuote(s.Stdout))
	if s.Stderr == s.Stdout && s.Stdout != "/dev/null" {
		b.WriteString(" 2>&1\n")
	} else {
		fmt.Fprintf(&b, " 2>%s\n", shellQuote(s.Stderr))
	}
	b.WriteString("rc=$?\n")
	fmt.Fprintf(&b, "echo \"$rc\" > %s\n", ExitStatusName)
	b.WriteString("exit 0\n")
	return b.String(), nil
}
