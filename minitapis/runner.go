package minitapis

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

var (
	errCancelled = errors.New("job cancelled")
	errShutdown  = errors.New("server shutting down")
)

// Names of the files Tapis writes into the job directories.
const (
	wrapperScript = "tapisjob.sh"
	envFile       = "tapisjob.env"
	exitCodeFile  = "tapisjob.exitcode"
	pidFile       = "tapisjob.pid"
	setExecScript = "tapisjob_setexec.sh"
)

// jobRun carries the per-execution state of one job.
type jobRun struct {
	s  *Server
	js *jobState

	uuid      string
	isBatch   bool
	execRoot  *os.Root
	execDir   string // real paths on the machine running minitapis
	inputDir  string
	outputDir string
	execRel   string // rootDir-relative paths (no leading slash)
	inputRel  string
	outputRel string

	appExec      string // ZIP: relative path of the app executable
	zipFile      string // ZIP: archive name when staged from a URL
	finalMessage string

	cmd       *exec.Cmd
	pid       int
	done      chan struct{}
	waitErr   error
	procStart time.Time
}

func (s *Server) startJob(js *jobState) {
	s.mu.Lock()
	closed := s.closed
	if !closed {
		s.wg.Add(1)
	}
	s.mu.Unlock()
	if closed {
		s.setCondition(js, "JOB_INTERNAL_ERROR")
		s.setStatus(js, StatusFailed, "MINITAPIS_SHUTDOWN Server is shutting down.")
		return
	}
	go func() {
		defer s.wg.Done()
		s.runJob(js)
	}()
}

func (s *Server) runJob(js *jobState) {
	j := s.snapshot(js)
	r := &jobRun{s: s, js: js, uuid: j.UUID, isBatch: j.JobType == "BATCH"}
	defer func() {
		if r.execRoot != nil {
			r.execRoot.Close()
		}
	}()
	err := r.run()
	switch {
	case err == nil:
	case errors.Is(err, errCancelled):
		r.killProcess()
		r.finalMessage = ""
		r.terminal(StatusCancelled, fmt.Sprintf("JOBS_CMD_MSG_RECEIVED Job %s received a JOB_CANCEL command from JobsImpl-cancelCmdStatus with correlation id %s.", r.uuid, r.uuid))
	case errors.Is(err, errShutdown):
		r.killProcess()
	default:
		// Unrecoverable failure: JobQueueProcessor.failJob.
		r.killProcess()
		s.setCondition(js, "JOB_RECOVERY_FAILURE")
		r.terminal(StatusFailed, fmt.Sprintf("JOBS_WORKER_PROCESSING_ERROR An exception occurred on JobWorker minitapis-worker on queue %s running JobQueueProcessor while processing job %s: %v",
			defaultTapisQ, r.uuid, err))
	}
}

// terminal sets a terminal status and, atomically with it, replaces
// lastMessage with the job's final message if one was recorded
// (JobQueueProcessor.checkFinalMessageField).
func (r *jobRun) terminal(status, msg string) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	r.s.setStatusLocked(r.js, status, msg)
	if r.finalMessage != "" {
		r.js.job.LastMessage = r.finalMessage
	}
}

// stepErr tags a processing failure with the condition code to record.
type stepErr struct {
	cond string
	err  error
}

func (e *stepErr) Error() string { return e.err.Error() }
func (e *stepErr) Unwrap() error { return e.err }

func fail(cond string, err error) error {
	if err == nil || errors.Is(err, errCancelled) || errors.Is(err, errShutdown) {
		return err
	}
	return &stepErr{cond, err}
}

func (r *jobRun) run() (err error) {
	defer func() {
		var se *stepErr
		if errors.As(err, &se) {
			r.s.setCondition(r.js, se.cond)
		}
	}()
	// PENDING: batch parameter and launcher validation happen before any
	// state transition (JobQueueProcessor.process).
	if err := r.validateLauncher(); err != nil {
		return fail("JOB_INVALID_DEFINITION", err)
	}
	if err := r.transition(StatusProcessingInputs); err != nil {
		return err
	}
	if err := r.createDirs(); err != nil {
		return fail("JOB_FILES_SERVICE_ERROR", err)
	}
	if err := r.transition(StatusStagingInputs); err != nil {
		return err
	}
	if err := r.stageInputs(); err != nil {
		return fail("JOB_UNABLE_TO_STAGE_INPUTS", err)
	}
	if err := r.transition(StatusStagingJob); err != nil {
		return err
	}
	if err := r.stageJob(); err != nil {
		return fail("JOB_UNABLE_TO_STAGE_JOB", err)
	}
	if err := r.transition(StatusSubmittingJob); err != nil {
		return err
	}
	if err := r.launch(); err != nil {
		return fail("JOB_LAUNCH_FAILURE", err)
	}
	if err := r.transition(StatusQueued); err != nil {
		return err
	}
	if err := r.transition(StatusRunning); err != nil {
		return err
	}
	if err := r.monitor(); err != nil {
		return err
	}
	r.removeZipArchive()
	if err := r.transition(StatusArchiving); err != nil {
		return err
	}
	if err := r.archive(); err != nil {
		return fail("JOB_ARCHIVING_FAILED", err)
	}
	if err := r.checkCancel(); err != nil {
		return err
	}
	j := r.s.snapshot(r.js)
	if j.RemoteOutcome != nil && *j.RemoteOutcome == "FINISHED" {
		r.terminal(StatusFinished, "")
	} else {
		r.s.setCondition(r.js, "JOB_REMOTE_OUTCOME_ERROR")
		r.terminal(StatusFailed, "")
	}
	return nil
}

func (r *jobRun) checkCancel() error {
	select {
	case <-r.js.cancelCh:
		return errCancelled
	case <-r.s.ctx.Done():
		return errShutdown
	default:
		return nil
	}
}

// sleep waits d, returning early on cancel or shutdown.
func (r *jobRun) sleep(d time.Duration) error {
	if d <= 0 {
		return r.checkCancel()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-r.js.cancelCh:
		return errCancelled
	case <-r.s.ctx.Done():
		return errShutdown
	}
}

// transition pauses StepDelay, services pending BlockJob requests, then
// moves the job to newStatus.
func (r *jobRun) transition(newStatus string) error {
	if err := r.sleep(r.s.cfg.StepDelay); err != nil {
		return err
	}
	if err := r.drainBlocks(); err != nil {
		return err
	}
	r.s.setStatus(r.js, newStatus, "")
	return nil
}

func (r *jobRun) drainBlocks() error {
	for {
		select {
		case d := <-r.js.blockCh:
			if err := r.block(d); err != nil {
				return err
			}
		default:
			return nil
		}
	}
}

// block puts the job into BLOCKED for d and then restores its prior status.
func (r *jobRun) block(d time.Duration) error {
	prev := r.s.snapshot(r.js).Status
	r.s.setStatus(r.js, StatusBlocked, fmt.Sprintf("MINITAPIS_JOB_BLOCKED Job %s was put into recovery by fault injection while in status %s.", r.uuid, prev))
	if err := r.sleep(d); err != nil {
		return err
	}
	r.s.setStatus(r.js, prev, fmt.Sprintf("MINITAPIS_JOB_UNBLOCKED Job %s resumed processing in status %s.", r.uuid, prev))
	return nil
}

// ---------------------------------------------------------------------------
// PENDING / PROCESSING_INPUTS
// ---------------------------------------------------------------------------

func (r *jobRun) validateLauncher() error {
	rt := r.js.runtime
	if !r.isBatch {
		return nil
	}
	sched := r.js.scheduler
	if sched == "" {
		return fmt.Errorf("JOBS_SYSTEM_MISSING_SCHEDULER Job %s reports system %s does not define a scheduler for batch processing. ", r.uuid, r.js.execSys.ID)
	}
	if sched != "SLURM" || rt == "DOCKER" {
		return fmt.Errorf("JOBS_UNSUPPORTED_APP_RUNTIME JobLauncherFactory does not support the \"%s(%s)\" application runtime.", sched, rt)
	}
	return nil
}

func (r *jobRun) createDirs() error {
	j := r.s.snapshot(r.js)
	root, err := openRoot(r.js.execSys)
	if err != nil {
		return err
	}
	r.execRoot = root
	r.execRel, r.inputRel, r.outputRel = tapisRelPath(j.ExecSystemExecDir), tapisRelPath(j.ExecSystemInputDir), tapisRelPath(j.ExecSystemOutputDir)
	for _, d := range []string{r.inputRel, r.execRel, r.outputRel} {
		if d == "" {
			continue
		}
		if err := root.MkdirAll(d, 0o755); err != nil {
			return fmt.Errorf("JOBS_CREATE_DIR_ERROR Unable to create directory %s on system %s: %w", d, r.js.execSys.ID, err)
		}
	}
	base := r.js.execSys.hostRoot
	r.execDir = filepath.Join(base, filepath.FromSlash(r.execRel))
	r.inputDir = filepath.Join(base, filepath.FromSlash(r.inputRel))
	r.outputDir = filepath.Join(base, filepath.FromSlash(r.outputRel))
	return nil
}

// ---------------------------------------------------------------------------
// STAGING_INPUTS
// ---------------------------------------------------------------------------

func (r *jobRun) stageInputs() error {
	for _, in := range r.js.inputs {
		if err := r.checkCancel(); err != nil {
			return err
		}
		if isTapisLocal(in.SourceURL) {
			continue // in-place input: nothing is transferred
		}
		dest := tapisRelPath(path.Join(r.inputRel, in.TargetPath))
		err := r.s.fetchURL(r.execRoot, dest, in.SourceURL)
		if err != nil {
			if in.Optional {
				r.s.log.Info("optional input not staged", "uuid", r.uuid, "source", in.SourceURL, "err", err)
				continue
			}
			return fmt.Errorf("JOBS_FILE_TRANSFER_FAILED Transfer of %s to %s failed: %w", in.SourceURL, dest, err)
		}
		r.s.log.Info("input staged", "uuid", r.uuid, "source", in.SourceURL, "dest", dest)
	}
	return nil
}

// fetchURL copies a tapis:// or http(s):// source to dest within root.
func (s *Server) fetchURL(root *os.Root, dest, src string) error {
	switch {
	case strings.HasPrefix(src, "tapis://"):
		rest := strings.TrimPrefix(src, "tapis://")
		sysID, p, _ := strings.Cut(rest, "/")
		sys, ok := s.lookupSystem(sysID)
		if !ok {
			return fmt.Errorf("system %s not found", sysID)
		}
		srcRoot, err := openRoot(sys)
		if err != nil {
			return err
		}
		defer srcRoot.Close()
		return copyTree(srcRoot, tapisRelPath(p), root, dest)
	case strings.HasPrefix(src, "http://"), strings.HasPrefix(src, "https://"):
		resp, err := s.cfg.HTTPClient.Get(src)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			return fmt.Errorf("GET %s returned HTTP %d", src, resp.StatusCode)
		}
		return writeFileInRoot(root, dest, resp.Body, 0o644)
	default:
		return fmt.Errorf("unsupported source URL %s", src)
	}
}

// copyTree copies a file or directory between two os.Roots, preserving
// permission bits. Symlinks and special files are skipped.
func copyTree(src *os.Root, srcRel string, dst *os.Root, dstRel string) error {
	fi, err := src.Stat(rootName(srcRel))
	if err != nil {
		return err
	}
	if !fi.IsDir() {
		return copyFile(src, srcRel, dst, dstRel, fi.Mode().Perm())
	}
	return fs.WalkDir(src.FS(), rootName(srcRel), func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel := strings.TrimPrefix(strings.TrimPrefix(p, rootName(srcRel)), "/")
		target := path.Join(dstRel, rel)
		if d.IsDir() {
			if target == "" || target == "." {
				return nil
			}
			return dst.MkdirAll(target, 0o755)
		}
		if !d.Type().IsRegular() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		return copyFile(src, p, dst, target, info.Mode().Perm())
	})
}

func copyFile(src *os.Root, srcRel string, dst *os.Root, dstRel string, mode fs.FileMode) error {
	f, err := src.Open(srcRel)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := writeFileInRoot(dst, dstRel, f, mode); err != nil {
		return err
	}
	return dst.Chmod(dstRel, mode)
}

// ---------------------------------------------------------------------------
// STAGING_JOB (ZipStager)
// ---------------------------------------------------------------------------

const setExecScriptContent = `#!/bin/bash
#
# Script to determine Tapis application executable for application defined as runtime type of ZIP.
# If successful echo result and exit with 0.
# If unsuccessful echo a message and exit with 1 or 2.
#
# Set a default
APP_EXEC="tapisjob_app.sh"

# If default does not exist but manifest file is present then search manifest file
if [ ! -f "./tapisjob_app.sh" ] && [ -f "./tapisjob.manifest" ]; then
  APP_EXEC=$(grep -v "^#" tapisjob.manifest | grep "^tapisjob_executable=" | sed -E 's/(.*)=//')
fi

# Check for errors. If all OK then ensure that file is executable.
if [ -z "${APP_EXEC}" ]; then
  echo "ERROR: Unable to determine application executable."
  echo "ERROR: Please provide tapisjob_app.sh or a manifest specifying tapisjob_executable."
  exit 1
elif [ ! -f "./${APP_EXEC}" ]; then
  echo "ERROR: Looking for application executable = $APP_EXEC but file does not exist."
  exit 2
else
  chmod +x "./${APP_EXEC}"
fi
# Sometimes extraneous output precedes the output we are about to generate.
# Echo an empty line so we can be sure our output is the final line before we exit.
echo
echo "${APP_EXEC}"
exit 0
`

func (r *jobRun) stageJob() error {
	if r.js.runtime != "ZIP" {
		// The mock has no container runtime. Real Tapis would run
		// "singularity run" or "docker run" here.
		return fmt.Errorf("MINITAPIS_UNSUPPORTED_RUNTIME minitapis cannot launch %s %s jobs; only the ZIP runtime is executed.",
			r.js.runtime, r.js.job.JobType)
	}
	host := r.js.execSys.Host
	img := r.js.app.ContainerImage
	var zipPath, zipName string
	if strings.HasPrefix(img, "/") {
		// An absolute path on the exec host (not relative to rootDir). The
		// mock's exec host filesystem is <data>/hosts/<host>.
		clean := path.Clean(img)
		hostRoot, err := os.OpenRoot(r.s.hostDir(host))
		if err != nil {
			return err
		}
		_, err = hostRoot.Stat(strings.TrimPrefix(clean, "/"))
		hostRoot.Close()
		if err != nil {
			return fmt.Errorf("JOBS_ZIP_EXTRACT_ERROR App archive %s not found on host %s: %w", img, host, err)
		}
		zipPath = r.s.HostPath(host, clean)
		zipName = path.Base(clean)
	} else {
		m := jobFileInputURL.FindStringSubmatch(img)
		if m == nil {
			return fmt.Errorf("JOBS_ZIP_CONTAINER_URL_INVALID Job %s has an invalid containerImage URL for runtime ZIP: %s", r.uuid, img)
		}
		p := m[3]
		if p == "" {
			p = "/"
		}
		zipName = path.Base(path.Clean("/" + p))
		if zipName == "/" || zipName == "" {
			return fmt.Errorf("JOBS_ZIP_CONTAINER_FILENAME_ERR Job %s cannot determine the archive file name from containerImage %s (%s).", r.uuid, img, zipName)
		}
		dest := path.Join(r.execRel, zipName)
		if err := r.s.fetchURL(r.execRoot, dest, img); err != nil {
			return fmt.Errorf("JOBS_ZIP_STAGE_ERROR Unable to stage app archive %s for job %s: %w", img, r.uuid, err)
		}
		r.zipFile = zipName
		zipPath = filepath.Join(r.execDir, zipName)
	}
	isZip := strings.HasSuffix(zipName, ".zip")
	var cmd string
	if isZip {
		if _, err := exec.LookPath("unzip"); err != nil {
			return fmt.Errorf("JOBS_CMD_NOT_FOUND Command unzip not found on host %s.", host)
		}
		cmd = fmt.Sprintf("cd %s; unzip %s", singleQuote(r.execDir), singleQuote(zipPath))
	} else {
		cmd = fmt.Sprintf("cd %s; tar -xf %s", singleQuote(r.execDir), singleQuote(zipPath))
	}
	if out, rc := runShell(cmd); rc != 0 {
		return fmt.Errorf("JOBS_ZIP_EXTRACT_ERROR Extract command failed. Job: %s Host: %s Command: %s exitStatus: %d exitResult: \"%s\"",
			r.uuid, host, cmd, rc, strings.TrimSpace(out))
	}

	if err := writeFileInRoot(r.execRoot, path.Join(r.execRel, setExecScript), strings.NewReader(setExecScriptContent), 0o770); err != nil {
		return err
	}
	_ = r.execRoot.Chmod(path.Join(r.execRel, setExecScript), 0o770)
	// bash reads the script rather than exec'ing it. A file this process has
	// just written can still be open for writing in a child forked meanwhile
	// by another job's goroutine, and exec'ing it then fails with ETXTBSY
	// (golang/go#22315); bash exits 126.
	cmd = fmt.Sprintf("cd %s; /bin/bash ./%s", singleQuote(r.execDir), setExecScript)
	out, rc := runShell(cmd)
	_ = r.execRoot.Remove(path.Join(r.execRel, setExecScript))
	if rc != 0 {
		return fmt.Errorf("JOBS_ZIP_SETEXEC_ERROR Script to determine app executable failed. Job: %s Host: %s Command: %s exitStatus: %d exitResult: \"%s\"",
			r.uuid, host, cmd, rc, strings.TrimSpace(out))
	}
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	r.appExec = strings.TrimSpace(lines[len(lines)-1])

	if err := writeFileInRoot(r.execRoot, path.Join(r.execRel, wrapperScript), strings.NewReader(r.wrapperScript(false)), 0o770); err != nil {
		return err
	}
	_ = r.execRoot.Chmod(path.Join(r.execRel, wrapperScript), 0o770)
	if err := writeFileInRoot(r.execRoot, path.Join(r.execRel, envFile), strings.NewReader(r.envFileContent()), 0o660); err != nil {
		return err
	}
	return r.execRoot.Chmod(path.Join(r.execRel, envFile), 0o660)
}

// jobFileInputURL is JobFileInput.URL_PATTERN.
var jobFileInputURL = regexp.MustCompile(`(http://|https://|tapis://)([\w -.]+)/?(.*)`)

func runShell(cmd string) (string, int) {
	c := exec.Command("/bin/bash", "-c", cmd)
	out, err := c.CombinedOutput()
	if err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			return string(out), ee.ExitCode()
		}
		return string(out) + err.Error(), -1
	}
	return string(out), 0
}

// singleQuote is TapisUtils.alwaysSingleQuote.
func singleQuote(s string) string {
	if s == "" {
		return s
	}
	if len(s) > 1 && strings.HasPrefix(s, "'") && strings.HasSuffix(s, "'") && !strings.Contains(s[1:len(s)-1], "'") {
		return s
	}
	if len(s) > 1 && strings.HasPrefix(s, "'") && strings.HasSuffix(s, "'") {
		s = s[1 : len(s)-1]
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

var safePathPattern = regexp.MustCompile("^[^ &><|;`]+$")

// conditionalQuote is TapisUtils.conditionalQuote: values without spaces or
// shell metacharacters are written unquoted (so $VAR in a value expands).
func conditionalQuote(s string) string {
	if strings.TrimSpace(s) == "" {
		return s
	}
	if len(s) > 1 && strings.HasPrefix(s, `"`) && strings.HasSuffix(s, `"`) && !strings.Contains(s[1:len(s)-1], `"`) {
		return s
	}
	if safePathPattern.MatchString(s) {
		return s
	}
	if len(s) > 1 && strings.HasPrefix(s, `"`) && strings.HasSuffix(s, `"`) {
		s = s[1 : len(s)-1]
	}
	return `"` + strings.ReplaceAll(s, `"`, `\"`) + `"`
}

// envFileContent is JobUtils.generateEnvVarFileContentForZip over the
// job's envVariables (user variables and _tapis macros).
//
// Deviation: the directory variables are exported as their real paths on
// the machine running minitapis, so a script that cd's into them works.
// Real Tapis exports the rootDir-relative value, which equals the real path
// only when rootDir is "/". The Job's parameterSet keeps the Tapis values.
func (r *jobRun) envFileContent() string {
	realDirs := map[string]string{
		"_tapisJobWorkingDir":       filepath.Join(r.js.execSys.hostRoot, filepath.FromSlash(tapisRelPath(r.js.params.envValue("_tapisJobWorkingDir")))),
		"_tapisExecSystemExecDir":   r.execDir,
		"_tapisExecSystemInputDir":  r.inputDir,
		"_tapisExecSystemOutputDir": r.outputDir,
	}
	var b strings.Builder
	for _, kv := range r.js.params.EnvVariables {
		v := kv.Value
		if rv, ok := realDirs[kv.Key]; ok {
			v = rv
		}
		b.WriteString("export " + kv.Key + "=")
		if v != "" {
			b.WriteString(conditionalQuote(v))
		}
		b.WriteString("\n")
	}
	return b.String()
}

func (ps *jobParameterSet) envValue(key string) string {
	for _, kv := range ps.EnvVariables {
		if kv.Key == key {
			return kv.Value
		}
	}
	return ""
}

// appArguments is AbstractJobExecStager.concatAppArguments: each arg is
// appended as " " + arg, unquoted.
func (r *jobRun) appArguments() string {
	var b strings.Builder
	for _, a := range r.js.params.AppArgs {
		b.WriteString(" " + a.Arg)
	}
	return b.String()
}

func (r *jobRun) outputRedirect() string {
	lc := r.js.params.LogConfig
	out := filepath.Join(r.outputDir, lc.StdoutFilename)
	if lc.StdoutFilename == lc.StderrFilename {
		return " > " + singleQuote(out) + " 2>&1"
	}
	return " 2> " + singleQuote(filepath.Join(r.outputDir, lc.StderrFilename)) + " 1> " + singleQuote(out)
}

func (r *jobRun) cmdPrefix() string {
	j := r.js.job
	var parts []string
	if j.IsMpi && j.MpiCmd != nil && *j.MpiCmd != "" {
		parts = append(parts, *j.MpiCmd)
	}
	if j.CmdPrefix != nil && *j.CmdPrefix != "" {
		parts = append(parts, *j.CmdPrefix)
	}
	if len(parts) == 0 {
		return ""
	}
	return strings.Join(parts, " ") + " "
}

// launchLine is the single command line ZipRunCmd generates. foreground
// drops FORK's "nohup ... &" so the mock can wait on the process.
func (r *jobRun) launchLine(foreground bool) string {
	var b strings.Builder
	fork := !r.isBatch && !foreground
	if fork {
		b.WriteString("nohup ")
	}
	b.WriteString(r.cmdPrefix())
	b.WriteString("./" + singleQuote(r.appExec))
	b.WriteString(r.appArguments())
	b.WriteString(r.outputRedirect())
	if fork {
		b.WriteString(" &\npid=$!\necho $pid > ./" + pidFile + "\necho $pid\n")
	} else {
		b.WriteString("\n")
	}
	return b.String()
}

func (r *jobRun) zipCommand(foreground bool) string {
	var b strings.Builder
	b.WriteString("# Issue launch command for application executable.\n")
	b.WriteString("# Format: nohup ./tapisjob_app.sh > tapisjob.out 2>&1 &\n\n")
	b.WriteString("# Export Tapis and user defined environment variables.\n")
	b.WriteString(". ./" + envFile + "\n\n")
	b.WriteString("# Launch app executable.\n")
	b.WriteString(r.launchLine(foreground))
	return b.String()
}

// wrapperScript generates tapisjob.sh as ZipStager does.
func (r *jobRun) wrapperScript(foreground bool) string {
	var b strings.Builder
	b.WriteString("#!/bin/bash\n\n")
	b.WriteString("# This script was auto-generated by the Tapis Jobs Service for the purpose\n")
	b.WriteString("# of running a Tapis application.  The order of execution is as follows:\n")
	b.WriteString("#\n")
	if r.isBatch {
		b.WriteString("#   1. The batch scheduler options are passed to the scheduler, including any\n")
		b.WriteString("#      user-specified, scheduler-managed environment variables.\n")
	} else {
		b.WriteString("#   1. Standard Tapis and user-supplied environment variables are exported.\n")
	}
	b.WriteString("#   2. The application container is run with container options, environment\n")
	b.WriteString("#      variables and application parameters as supplied in the Tapis job,\n")
	b.WriteString("#      application and system definitions.\n")
	b.WriteString("\n")
	if r.isBatch {
		b.WriteString(r.slurmDirectives())
	}
	b.WriteString(r.zipCommand(foreground))
	return b.String()
}

var optionPattern = regexp.MustCompile(`^\s*(--?[^=\s]*)\s*=?\s*(\S*)\s*$`)

// slurmDirectives is SlurmOptions.getBatchDirectives: user scheduler
// options, then the Tapis-set options, emitted sorted by option name.
func (r *jobRun) slurmDirectives() string {
	j := r.js.job
	d := map[string]string{}
	for _, o := range r.js.params.SchedulerOptions {
		m := optionPattern.FindStringSubmatch(o.Arg)
		if m == nil || m[1] == "--tapis-profile" {
			continue
		}
		d[m[1]] = m[2]
	}
	d["--nodes"] = strconv.Itoa(j.NodeCount)
	d["--ntasks"] = strconv.Itoa(j.NodeCount * j.CoresPerNode)
	d["--time"] = strconv.Itoa(j.MaxMinutes)
	d["--mem"] = strconv.Itoa(j.MemoryMB)
	if j.RemoteQueue != nil {
		d["--partition"] = *j.RemoteQueue
	}
	if d["--job-name"] == "" {
		d["--job-name"] = wrapperScript
	}
	if _, ok := d["--output"]; !ok {
		lc := r.js.params.LogConfig
		d["--output"] = singleQuote(filepath.Join(r.outputDir, lc.StdoutFilename))
		if _, ok := d["--error"]; !ok && lc.StdoutFilename != lc.StderrFilename {
			d["--error"] = singleQuote(filepath.Join(r.outputDir, lc.StderrFilename))
		}
	}
	keys := sortedKeys(d)
	var b strings.Builder
	b.WriteString("# Slurm directives.\n")
	for _, k := range keys {
		b.WriteString("#SBATCH " + k)
		if d[k] != "" {
			b.WriteString(" " + d[k])
		}
		b.WriteString("\n")
	}
	b.WriteString("\n")
	return b.String()
}

// ---------------------------------------------------------------------------
// SUBMITTING_JOB / QUEUED / RUNNING
// ---------------------------------------------------------------------------

func (r *jobRun) launch() error {
	var c *exec.Cmd
	env := os.Environ()
	if r.isBatch {
		// The mock is the Slurm: run the batch script in the exec dir with
		// its stdout/stderr going to the --output file.
		c = exec.Command("/bin/bash", wrapperScript)
		lc := r.js.params.LogConfig
		out, err := os.OpenFile(filepath.Join(r.outputDir, lc.StdoutFilename), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		defer out.Close()
		c.Stdout, c.Stderr = out, out
	} else {
		// FORK: the same command as tapisjob.sh, run in the foreground so
		// the mock can wait for it (real Tapis polls the nohup'd pid).
		c = exec.Command("/bin/bash", "-c", r.zipCommand(true))
	}
	c.Dir = r.execDir
	c.Env = env
	c.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := c.Start(); err != nil {
		return fmt.Errorf("JOBS_LAUNCH_ERROR Unable to launch job %s on host %s: %w", r.uuid, r.js.execSys.Host, err)
	}
	r.cmd = c
	r.pid = c.Process.Pid
	r.procStart = time.Now()
	r.done = make(chan struct{})
	go func() {
		r.waitErr = c.Wait()
		close(r.done)
	}()
	pid := strconv.Itoa(r.pid)
	if !r.isBatch {
		_ = writeFileInRoot(r.execRoot, path.Join(r.execRel, pidFile), strings.NewReader(pid+"\n"), 0o644)
	}
	r.s.mu.Lock()
	r.js.job.RemoteJobID = &pid
	r.s.mu.Unlock()
	r.s.log.Info("job launched", "uuid", r.uuid, "pid", r.pid, "jobType", r.js.job.JobType, "dir", r.execDir)
	return nil
}

// killProcess terminates the job's process group: SIGTERM, then SIGKILL
// after a grace period (scancel / kill semantics).
func (r *jobRun) killProcess() {
	if r.cmd == nil || r.done == nil {
		return
	}
	select {
	case <-r.done:
		return
	default:
	}
	_ = syscall.Kill(-r.pid, syscall.SIGTERM)
	select {
	case <-r.done:
	case <-time.After(time.Second):
		_ = syscall.Kill(-r.pid, syscall.SIGKILL)
		<-r.done
	}
}

// monitor waits for the process, enforcing maxMinutes and servicing
// cancel and block requests, then records the remote outcome.
func (r *jobRun) monitor() error {
	j := r.s.snapshot(r.js)
	limit := time.Duration(j.MaxMinutes) * r.s.cfg.MinuteDuration
	deadline := time.NewTimer(time.Until(r.procStart.Add(limit)))
	defer deadline.Stop()
	for {
		select {
		case <-r.done:
			return r.recordOutcome(false)
		case <-deadline.C:
			r.killProcess()
			if r.isBatch {
				// Slurm kills the job at its time limit: state TIMEOUT.
				return r.recordOutcome(true)
			}
			// FORK: the Tapis monitor's TIME_EXPIRED policy fails the job
			// directly from RUNNING (no archiving).
			r.s.mu.Lock()
			r.js.job.RemoteOutcome = strPtr("FAILED")
			r.js.job.Condition = orCond(r.js.job.Condition, "JOB_EXECUTION_MONITORING_TIMEOUT")
			r.s.mu.Unlock()
			r.finalMessage = "JOBS_EARLY_TERMINATION Job terminated by Tapis because: TIME_EXPIRED"
			return errors.New("JOBS_MONITOR_EARLY_TERMINATION Job " + r.uuid + " monitoring terminated early: TIME_EXPIRED")
		case <-r.js.cancelCh:
			return errCancelled
		case <-r.s.ctx.Done():
			return errShutdown
		case d := <-r.js.blockCh:
			if err := r.block(d); err != nil {
				return err
			}
		}
	}
}

func orCond(cur *string, cond string) *string {
	if cur != nil {
		return cur
	}
	return &cond
}

// recordOutcome is AbstractJobMonitor.monitoringIsDone plus the
// scheduler-specific exit code handling.
func (r *jobRun) recordOutcome(timedOut bool) error {
	var code string
	failed := false
	switch {
	case r.isBatch:
		// SlurmMonitor: remoteResultInfo is sacct's ExitCode column
		// ("exit:signal"); a nonzero exit is Slurm state FAILED.
		state := "COMPLETED"
		exit, sig := 0, 0
		if ps := r.cmd.ProcessState; ps != nil {
			if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
				sig = int(ws.Signal())
			} else {
				exit = ps.ExitCode()
			}
		}
		code = fmt.Sprintf("%d:%d", exit, sig)
		switch {
		case timedOut:
			state, code = "TIMEOUT", "0:0"
		case exit != 0 || sig != 0:
			state = "FAILED"
		}
		if state != "COMPLETED" {
			failed = true
			cond := "SCHEDULER_TERMINATED"
			if state == "TIMEOUT" {
				cond = "SCHEDULER_TIMEOUT"
			}
			r.s.setCondition(r.js, cond)
			r.finalMessage = fmt.Sprintf("JOBS_USER_APP_FAILURE The user application (%d) ended with remote status \"%s\" and returned exit code: %s.",
				r.pid, state, code)
		}
	default:
		// ZipNativeMonitor: the exit code is the content of
		// <outputDir>/tapisjob.exitcode, "0" (success) if absent.
		code = "0"
		if b, err := r.execRoot.ReadFile(path.Join(r.outputRel, exitCodeFile)); err == nil {
			if v := strings.TrimSpace(string(b)); v != "" {
				if _, err := strconv.Atoi(v); err == nil {
					code = v
				}
			}
		}
		failed = code != "0"
	}
	now := jnow()
	r.s.mu.Lock()
	j := &r.js.job
	outcome := "FINISHED"
	if failed {
		if j.ArchiveOnAppError || j.ArchiveMode == "ALWAYS" {
			outcome = "FAILED"
		} else {
			outcome = "FAILED_SKIP_ARCHIVE"
		}
	}
	j.RemoteOutcome = &outcome
	j.RemoteResultInfo = &code
	j.RemoteEnded = now
	j.RemoteLastStatusCheck = now
	j.RemoteChecksSuccess++
	r.s.mu.Unlock()
	r.s.log.Info("job process ended", "uuid", r.uuid, "pid", r.pid, "remoteResultInfo", code, "remoteOutcome", outcome)
	return nil
}

// removeZipArchive deletes a URL-staged app archive unless the app asked
// to keep it with --tapis-zip-save.
func (r *jobRun) removeZipArchive() {
	if r.zipFile == "" {
		return
	}
	for _, a := range r.js.params.ContainerArgs {
		if a.Arg == "--tapis-zip-save" {
			return
		}
	}
	_ = r.execRoot.Remove(path.Join(r.execRel, r.zipFile))
}

// ---------------------------------------------------------------------------
// ARCHIVING
// ---------------------------------------------------------------------------

func matchesAll(filters []string) bool {
	for _, f := range filters {
		if f == "**/*" || f == "REGEX(.*)" {
			return true
		}
	}
	return false
}

func matchFilter(filter, p string) bool {
	if strings.HasPrefix(filter, "REGEX:") {
		re, err := regexp.Compile("^(?:" + filter[len("REGEX:"):] + ")$")
		return err == nil && re.MatchString(p)
	}
	re, err := globToRegexp(filter)
	return err == nil && re.MatchString(p)
}

func (r *jobRun) archive() error {
	j := r.s.snapshot(r.js)
	if (j.RemoteOutcome != nil && *j.RemoteOutcome == "FAILED_SKIP_ARCHIVE") || j.ArchiveMode == "NEVER" {
		r.s.log.Info("archiving off", "uuid", r.uuid, "archiveMode", j.ArchiveMode)
		return nil
	}
	af := r.js.params.ArchiveFilter
	same := j.ArchiveSystemID == j.ExecSystemID && j.ArchiveSystemDir == j.ExecSystemOutputDir
	if same && !af.IncludeLaunchFiles {
		return nil
	}
	archRoot := r.execRoot
	if r.js.archSys != r.js.execSys {
		ar, err := openRoot(r.js.archSys)
		if err != nil {
			return err
		}
		defer ar.Close()
		archRoot = ar
	}
	archRel := tapisRelPath(j.ArchiveSystemDir)
	if archRel != "" {
		if err := archRoot.MkdirAll(archRel, 0o755); err != nil {
			return fmt.Errorf("JOBS_ARCHIVE_MKDIR_ERROR %w", err)
		}
	}
	sameAsExec := j.ArchiveSystemID == j.ExecSystemID && archRel == r.execRel
	if af.IncludeLaunchFiles && !sameAsExec {
		for _, f := range []string{wrapperScript, envFile} {
			src := path.Join(r.execRel, f)
			fi, err := r.execRoot.Stat(src)
			if err != nil {
				continue
			}
			if err := copyFile(r.execRoot, src, archRoot, path.Join(archRel, f), fi.Mode().Perm()); err != nil {
				return fmt.Errorf("JOBS_ARCHIVE_COPY_ERROR %w", err)
			}
		}
	}
	if same || matchesAll(af.Excludes) {
		return nil
	}
	if len(af.Excludes) == 0 && (len(af.Includes) == 0 || matchesAll(af.Includes)) {
		return copyTree(r.execRoot, r.outputRel, archRoot, archRel)
	}
	// Filtered: list the output tree and apply excludes, then includes, to
	// paths relative to the output directory.
	var files []string
	err := fs.WalkDir(r.execRoot.FS(), rootName(r.outputRel), func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.Type().IsRegular() {
			files = append(files, strings.TrimPrefix(strings.TrimPrefix(p, rootName(r.outputRel)), "/"))
		}
		return nil
	})
	if err != nil {
		return err
	}
	sort.Strings(files)
	for _, f := range files {
		excluded := false
		for _, x := range af.Excludes {
			excluded = excluded || matchFilter(x, f)
		}
		if excluded {
			continue
		}
		if len(af.Includes) > 0 && !matchesAll(af.Includes) {
			included := false
			for _, in := range af.Includes {
				included = included || matchFilter(in, f)
			}
			if !included {
				continue
			}
		}
		src := path.Join(r.outputRel, f)
		fi, err := r.execRoot.Stat(src)
		if err != nil {
			return err
		}
		if err := copyFile(r.execRoot, src, archRoot, path.Join(archRel, f), fi.Mode().Perm()); err != nil {
			return err
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Job output endpoints
// ---------------------------------------------------------------------------

// outputLocation is DataLocator.getJobOutputSystemInfo: archived output for
// FINISHED jobs and FAILED jobs whose outcome was not FAILED_SKIP_ARCHIVE,
// otherwise the exec system output directory.
func (s *Server) outputLocation(js *jobState) (*System, string) {
	j := s.snapshot(js)
	if j.Status == StatusFinished || (j.Status == StatusFailed && (j.RemoteOutcome == nil || *j.RemoteOutcome != "FAILED_SKIP_ARCHIVE")) {
		return js.archSys, j.ArchiveSystemDir
	}
	return js.execSys, j.ExecSystemOutputDir
}

func (s *Server) outputPreamble(w http.ResponseWriter, r *http.Request) (*jobState, *System, string, bool) {
	user := userFrom(r)
	uuid := r.PathValue("uuid")
	js, ok := s.lookupJob(uuid, user)
	if !ok {
		s.writeJobNotFound(w, "Job", uuid)
		return nil, nil, "", false
	}
	j := s.snapshot(js)
	if !isTerminal(j.Status) && !queryBool(r, "allowIfRunning") {
		s.writeJava(w, http.StatusBadRequest, "error",
			fmt.Sprintf("JOBS_JOB_NOT_TERMINATED Job %s has not terminated yet: user %s tenant: %s job status: %s ", uuid, user, s.cfg.TenantID, j.Status),
			map[string]string{"name": uuid}, nil)
		return nil, nil, "", false
	}
	sys, dir := s.outputLocation(js)
	return js, sys, tapisRelPath(path.Join(dir, r.PathValue("path"))), true
}

func (s *Server) handleOutputList(w http.ResponseWriter, r *http.Request) {
	js, sys, rel, ok := s.outputPreamble(w, r)
	if !ok {
		return
	}
	limit, _ := queryInt(r, "limit", 100)
	skip, _ := queryInt(r, "skip", 0)
	root, err := openRoot(sys)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer root.Close()
	list, err := listPath(root, sys.ID, rel, false)
	if err != nil {
		code := http.StatusInternalServerError
		if errors.Is(err, fs.ErrNotExist) {
			code = http.StatusNotFound
		}
		s.writeError(w, code, fmt.Sprintf("FILES_REMOTE_FILESLIST_ERROR Unable to list files on system %s at %s (limit %d, skip %d) for %s@%s: %v",
			sys.ID, rel, limit, skip, js.job.Owner, s.cfg.TenantID, err))
		return
	}
	list = page(list, skip, limit)
	s.writeSuccess(w, http.StatusOK, fmt.Sprintf("JOBS_OUTPUT_FILES_LIST_RETRIEVED Job %s output files list retrieved for the user %s in the tenant %s.",
		js.job.UUID, userFrom(r), s.cfg.TenantID), list)
}

func (s *Server) handleOutputDownload(w http.ResponseWriter, r *http.Request) {
	js, sys, rel, ok := s.outputPreamble(w, r)
	if !ok {
		return
	}
	root, err := openRoot(sys)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer root.Close()
	fi, err := root.Stat(rootName(rel))
	if err != nil {
		code := http.StatusInternalServerError
		if errors.Is(err, fs.ErrNotExist) {
			code = http.StatusNotFound
		}
		s.writeError(w, code, fmt.Sprintf("FILES_REMOTE_DOWNLOAD_ERROR Unable to download %s from system %s: %v", rel, sys.ID, err))
		return
	}
	if !fi.IsDir() && !queryBool(r, "compress") {
		serveRootFile(w, root, rel, fi)
		return
	}
	if fi.IsDir() {
		f, err := root.Open(rootName(rel))
		if err == nil {
			ents, _ := f.ReadDir(1)
			f.Close()
			if len(ents) == 0 {
				s.writeSuccess(w, http.StatusOK, fmt.Sprintf("JOBS_OUTPUT_FILES_EMPTY Job %s has no output files at %s.", js.job.UUID, rel), nil)
				return
			}
		}
	}
	var buf bytes.Buffer
	if err := zipTree(&buf, root, rel); err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%s.zip", js.job.UUID))
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, &buf)
}
