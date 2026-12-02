package minitapis

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestZipBatchJobEndToEnd(t *testing.T) {
	e := newTestEnv(t)
	e.setupZip("BATCH")
	sub := e.submit(jobReq(map[string]any{
		"description": "job ${JobName} for ${JobOwner}",
		"tags":        []string{"b", "a"},
		"notes":       map[string]any{"k": "v"},
		"fileInputs": []map[string]any{{
			"name": "in1", "sourceUrl": "tapis://storage/inputs/in.txt", "targetPath": "in.txt", "envKey": "IN1",
		}},
		"parameterSet": map[string]any{
			"appArgs":      []map[string]any{{"arg": "hello world"}, {"name": "uuid", "arg": "--id=${JobUUID}"}},
			"envVariables": []map[string]any{{"key": "EXTRA", "value": "x y"}},
		},
	}))

	// The submit response is the full Job, still PENDING.
	if sub.Status != StatusPending || sub.LastMessage != "Job created" || !strings.HasSuffix(sub.UUID, "-007") {
		t.Errorf("submit result: status=%s lastMessage=%q uuid=%s", sub.Status, sub.LastMessage, sub.UUID)
	}
	if sub.Description != "job test-job for "+testUser {
		t.Errorf("description macros: %q", sub.Description)
	}
	wantDir := "/workdir/jobs/" + sub.UUID
	if sub.ExecSystemExecDir != wantDir || sub.ExecSystemInputDir != wantDir || sub.ExecSystemOutputDir != wantDir+"/output" {
		t.Errorf("dirs: %s %s %s", sub.ExecSystemExecDir, sub.ExecSystemInputDir, sub.ExecSystemOutputDir)
	}
	// Archive system defaults to the exec system and, then, archive dir to the output dir.
	if sub.ArchiveSystemID != "hpc" || sub.ArchiveSystemDir != sub.ExecSystemOutputDir {
		t.Errorf("archive defaults: %s %s", sub.ArchiveSystemID, sub.ArchiveSystemDir)
	}
	if sub.NodeCount != 1 || sub.CoresPerNode != 1 || sub.MemoryMB != 100 || sub.MaxMinutes != 10 ||
		sub.ArchiveMode != "ALWAYS" || !sub.ArchiveOnAppError || sub.JobType != "BATCH" ||
		deref(sub.ExecSystemLogicalQueue) != "normal" || deref(sub.RemoteQueue) != "debug" {
		t.Errorf("defaults: %+v", sub)
	}

	j := e.waitStatus(sub.UUID, StatusFinished, StatusFailed)
	if j.Status != StatusFinished || deref(j.Condition) != "NORMAL_COMPLETION" {
		t.Fatalf("job ended %s/%s: %s", j.Status, deref(j.Condition), j.LastMessage)
	}
	if deref(j.RemoteResultInfo) != "0:0" || deref(j.RemoteOutcome) != "FINISHED" || j.RemoteJobID == nil ||
		j.RemoteSubmitted == nil || j.RemoteStarted == nil || j.RemoteEnded == nil || j.Ended == nil {
		t.Errorf("remote fields: %+v", j)
	}
	if j.LastMessage != "Setting job status to FINISHED." {
		t.Errorf("lastMessage = %q", j.LastMessage)
	}

	// The real status sequence, observed through the history endpoint.
	want := []string{StatusPending, StatusProcessingInputs, StatusStagingInputs, StatusStagingJob,
		StatusSubmittingJob, StatusQueued, StatusRunning, StatusArchiving, StatusFinished}
	if got := e.history(sub.UUID); !slices.Equal(got, want) {
		t.Errorf("history = %v\nwant      %v", got, want)
	}

	// Output: listed from the archive dir (== output dir); launch files are archived too.
	env := e.call("GET", "/v3/jobs/"+sub.UUID+"/output/list/", nil, 200)
	list := listing(t, env)
	for _, n := range []string{"tapisjob.out", "tapisjob.sh", "tapisjob.env", "result.dat"} {
		if !strings.Contains(","+names(list)+",", ","+n+",") {
			t.Errorf("output list %s missing %s", names(list), n)
		}
	}
	r := e.download(sub.UUID, "tapisjob.out")
	out := string(r.body)
	if r.code != 200 {
		t.Fatalf("download: %d %s", r.code, out)
	}
	// appArgs are joined unquoted: "hello world" becomes two arguments.
	for _, s := range []string{"argc=3\n", "arg=hello\n", "arg=world\n", "arg=--id=" + sub.UUID + "\n",
		"job=" + sub.UUID, "in1=in.txt", "input-contents", "greeting=from app", "pwd=" + e.srv.HostPath("hpc-host", wantDir) + "\n"} {
		if !strings.Contains(out, s) {
			t.Errorf("tapisjob.out missing %q:\n%s", s, out)
		}
	}
	if !strings.Contains(out, "workdir="+e.srv.HostPath("hpc-host", "/workdir")) {
		t.Errorf("_tapisJobWorkingDir in the job is not the real path:\n%s", out)
	}
	// The URL-staged app archive is removed from the exec dir.
	execDir := e.srv.HostPath("hpc-host", sub.ExecSystemExecDir)
	if _, err := os.Stat(filepath.Join(execDir, "runner.zip")); err == nil {
		t.Errorf("runner.zip not removed after the job")
	}
	script, _ := os.ReadFile(filepath.Join(execDir, "tapisjob.sh"))
	for _, s := range []string{"#SBATCH --job-name tapisjob.sh", "#SBATCH --partition debug", "#SBATCH --time 10",
		"#SBATCH --mem 100", "#SBATCH --ntasks 1", ". ./tapisjob.env", "./'tapisjob_app.sh' hello world --id="} {
		if !strings.Contains(string(script), s) {
			t.Errorf("tapisjob.sh missing %q:\n%s", s, script)
		}
	}
	envf, _ := os.ReadFile(filepath.Join(execDir, "tapisjob.env"))
	for _, s := range []string{`export EXTRA="x y"`, "export GREETING=\"from app\"", "export IN1=in.txt", "export _tapisJobUUID=" + sub.UUID} {
		if !strings.Contains(string(envf), s) {
			t.Errorf("tapisjob.env missing %q:\n%s", s, envf)
		}
	}

	// List endpoint.
	env = e.call("GET", "/v3/jobs/list?computeTotal=true", nil, 200)
	var dtos []map[string]any
	json.Unmarshal(env.Result, &dtos)
	if len(dtos) != 1 || dtos[0]["uuid"] != sub.UUID || dtos[0]["condition"] != "NORMAL_COMPLETION" {
		t.Errorf("list = %s", env.Result)
	}
	var md map[string]any
	json.Unmarshal(env.Metadata, &md)
	if md["totalCount"] != float64(1) || md["recordLimit"] != float64(100) {
		t.Errorf("list metadata = %s", env.Metadata)
	}
	// Other users do not see the job.
	other := e.login("other", "otherpass")
	r = e.do("GET", "/v3/jobs/"+sub.UUID, nil, other)
	if r.code != 404 {
		t.Errorf("other user GET: %d", r.code)
	}
}

// TestJobSerializationQuirks checks the raw JSON of GET /v3/jobs/{uuid}.
func TestJobSerializationQuirks(t *testing.T) {
	e := newTestEnv(t)
	e.setupZip("FORK")
	sub := e.submit(jobReq(map[string]any{
		"tags":       []string{"z", "a"},
		"notes":      map[string]any{"project": "x", "n": 1},
		"fileInputs": []map[string]any{{"sourceUrl": "tapis://storage/inputs/in.txt"}},
	}))
	e.waitStatus(sub.UUID, StatusFinished)
	r := e.do("GET", "/v3/jobs/"+sub.UUID, nil, e.token)
	var raw struct {
		Status  string                     `json:"status"`
		Message string                     `json:"message"`
		Version string                     `json:"version"`
		Result  map[string]json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal(r.body, &raw); err != nil {
		t.Fatal(err)
	}
	if raw.Status != "success" || raw.Message != "JOBS_RETRIEVED Job "+sub.UUID+" retrieved." || raw.Version == "" {
		t.Errorf("envelope: %+v", raw)
	}
	res := raw.Result
	// fileInputs, parameterSet and subscriptions are JSON-encoded strings.
	for _, k := range []string{"fileInputs", "parameterSet", "subscriptions"} {
		var s string
		if err := json.Unmarshal(res[k], &s); err != nil {
			t.Errorf("%s is not a string: %s", k, res[k])
		}
	}
	var fiStr, psStr, subStr string
	json.Unmarshal(res["fileInputs"], &fiStr)
	json.Unmarshal(res["parameterSet"], &psStr)
	json.Unmarshal(res["subscriptions"], &subStr)
	var fi []map[string]any
	if err := json.Unmarshal([]byte(fiStr), &fi); err != nil || len(fi) != 1 {
		t.Fatalf("fileInputs %q: %v", fiStr, err)
	}
	// Unnamed input: targetPath defaults to the URL's file name.
	if fi[0]["targetPath"] != "in.txt" || fi[0]["sourceUrl"] != "tapis://storage/inputs/in.txt" || fi[0]["autoMountLocal"] != true {
		t.Errorf("fileInputs[0] = %v", fi[0])
	}
	var ps struct {
		AppArgs      []any `json:"appArgs"`
		EnvVariables []struct {
			Key   string `json:"key"`
			Value string `json:"value"`
		} `json:"envVariables"`
		ArchiveFilter map[string]any `json:"archiveFilter"`
		LogConfig     map[string]any `json:"logConfig"`
	}
	if err := json.Unmarshal([]byte(psStr), &ps); err != nil {
		t.Fatalf("parameterSet %q: %v", psStr, err)
	}
	env := map[string]string{}
	var keys []string
	for _, kv := range ps.EnvVariables {
		env[kv.Key] = kv.Value
		keys = append(keys, kv.Key)
	}
	if env["_tapisJobUUID"] != sub.UUID || env["_tapisExecSystemOutputDir"] != sub.ExecSystemOutputDir ||
		env["_tapisJobWorkingDir"] != "/workdir" || env["_tapisArchiveMode"] != "ALWAYS" || env["GREETING"] != "from app" ||
		env["_tapisStdoutFilename"] != "tapisjob.out" || env["_tapisSysHost"] != "hpc-host" {
		t.Errorf("parameterSet env: %v", env)
	}
	if !slices.IsSortedFunc(keys, func(a, b string) int { return strings.Compare(strings.ToLower(a), strings.ToLower(b)) }) {
		t.Errorf("envVariables not sorted case-insensitively: %v", keys)
	}
	if ps.LogConfig["stdoutFilename"] != "tapisjob.out" || ps.ArchiveFilter["includeLaunchFiles"] != true {
		t.Errorf("parameterSet logConfig/archiveFilter: %v %v", ps.LogConfig, ps.ArchiveFilter)
	}
	if subStr != "[]" {
		t.Errorf("subscriptions = %q", subStr)
	}
	// notes is a real object; tags a real, sorted array.
	var notes map[string]any
	if err := json.Unmarshal(res["notes"], &notes); err != nil || notes["project"] != "x" {
		t.Errorf("notes = %s", res["notes"])
	}
	if string(res["tags"]) != `["a","z"]` {
		t.Errorf("tags = %s", res["tags"])
	}
	// Gson serializeNulls: absent values are present as null.
	for _, k := range []string{"dtnSystemId", "remoteJobId2", "execSystemConstraints", "trackingId", "_fileInputsSpec", "_parameterSetModel"} {
		if v, ok := res[k]; !ok || string(v) != "null" {
			t.Errorf("%s = %s (present=%v), want null", k, v, ok)
		}
	}
	// FORK jobs have no logical queue.
	if string(res["execSystemLogicalQueue"]) != "null" || string(res["isMpi"]) != "false" {
		t.Errorf("execSystemLogicalQueue=%s isMpi=%s", res["execSystemLogicalQueue"], res["isMpi"])
	}
	// Instants: ISO-8601 UTC with Z.
	var created string
	json.Unmarshal(res["created"], &created)
	if _, err := time.Parse(time.RFC3339Nano, created); err != nil || !strings.HasSuffix(created, "Z") {
		t.Errorf("created = %q", created)
	}
	// FORK FINISHED: remoteResultInfo is the exitcode file content or "0".
	if string(res["remoteResultInfo"]) != `"0"` {
		t.Errorf("remoteResultInfo = %s", res["remoteResultInfo"])
	}
	// Status endpoint.
	st := e.call("GET", "/v3/jobs/"+sub.UUID+"/status", nil, 200)
	if string(st.Result) != `{"condition":"NORMAL_COMPLETION","status":"FINISHED"}` {
		t.Errorf("status result = %s", st.Result)
	}
}

func TestJobNotFoundQuirk(t *testing.T) {
	e := newTestEnv(t)
	for _, p := range []string{"/v3/jobs/nope-007", "/v3/jobs/nope-007/status"} {
		r := e.do("GET", p, nil, e.token)
		env := r.env(t)
		// HTTP 404, but the body says "success".
		if r.code != 404 || env.Status != "success" || !strings.HasPrefix(env.Message, "TAPIS_NOT_FOUND Job not found: nope-007") ||
			string(env.Result) != `{"name":"nope-007"}` {
			t.Errorf("%s: %d %+v", p, r.code, env)
		}
	}
	r := e.do("POST", "/v3/jobs/nope-007/cancel", nil, e.token)
	if env := r.env(t); r.code != 404 || env.Status != "success" {
		t.Errorf("cancel missing: %d %+v", r.code, env)
	}
}

func TestFailingBatchJob(t *testing.T) {
	e := newTestEnv(t)
	e.setupZip("BATCH")
	sub := e.submit(jobReq(map[string]any{"parameterSet": envVars("EXIT_CODE", "3")}))
	j := e.waitStatus(sub.UUID, StatusFinished, StatusFailed)
	if j.Status != StatusFailed {
		t.Fatalf("status %s", j.Status)
	}
	// Slurm reports state FAILED, which SlurmMonitor maps to SCHEDULER_TERMINATED.
	wantMsg := `JOBS_USER_APP_FAILURE The user application (` + deref(j.RemoteJobID) + `) ended with remote status "FAILED" and returned exit code: 3:0.`
	if deref(j.RemoteResultInfo) != "3:0" || deref(j.RemoteOutcome) != "FAILED" ||
		deref(j.Condition) != "SCHEDULER_TERMINATED" || j.LastMessage != wantMsg {
		t.Errorf("failed job: result=%s outcome=%s cond=%s msg=%q", deref(j.RemoteResultInfo), deref(j.RemoteOutcome), deref(j.Condition), j.LastMessage)
	}
	// A failed app still goes through ARCHIVING, and its output is archived.
	hist := e.history(sub.UUID)
	if !slices.Contains(hist, StatusArchiving) || hist[len(hist)-1] != StatusFailed {
		t.Errorf("history %v", hist)
	}
	if r := e.download(sub.UUID, "result.dat"); r.code != 200 {
		t.Errorf("output of failed job: %d", r.code)
	}
}

func TestFailingForkJob(t *testing.T) {
	e := newTestEnv(t)
	e.setupZip("FORK")
	// FORK reads <outputDir>/tapisjob.exitcode.
	sub := e.submit(jobReq(map[string]any{"parameterSet": envVars("WRITE_EXITCODE", "5")}))
	j := e.waitStatus(sub.UUID, StatusFinished, StatusFailed)
	if j.Status != StatusFailed || deref(j.RemoteResultInfo) != "5" || deref(j.Condition) != "JOB_REMOTE_OUTCOME_ERROR" ||
		deref(j.RemoteOutcome) != "FAILED" || j.LastMessage != "Setting job status to FAILED." {
		t.Errorf("fork failure: %s %s %s %s %q", j.Status, deref(j.RemoteResultInfo), deref(j.Condition), deref(j.RemoteOutcome), j.LastMessage)
	}
	// Without the exit code file a FORK job is assumed to have succeeded,
	// whatever its shell exit status.
	sub = e.submit(jobReq(map[string]any{"parameterSet": envVars("EXIT_CODE", "7")}))
	j = e.waitStatus(sub.UUID, StatusFinished, StatusFailed)
	if j.Status != StatusFinished || deref(j.RemoteResultInfo) != "0" {
		t.Errorf("fork exit 7 without exitcode file: %s %s", j.Status, deref(j.RemoteResultInfo))
	}
}

func TestArchiveModes(t *testing.T) {
	e := newTestEnv(t)
	e.setupZip("BATCH")
	e.call("POST", "/v3/systems", storageSystem("archive", "archive-host"), 201)

	// Separate archive system: default dir /jobs/${JobUUID}/archive, filters apply.
	sub := e.submit(jobReq(map[string]any{
		"archiveSystemId": "archive",
		"parameterSet": map[string]any{
			"archiveFilter": map[string]any{"includes": []string{"*.out", "*.dat"}, "includeLaunchFiles": false},
		},
	}))
	if sub.ArchiveSystemDir != "/jobs/"+sub.UUID+"/archive" {
		t.Errorf("archiveSystemDir = %s", sub.ArchiveSystemDir)
	}
	e.waitStatus(sub.UUID, StatusFinished)
	list := listing(t, e.call("GET", "/v3/files/ops/archive/jobs/"+sub.UUID+"/archive", nil, 200))
	if names(list) != "result.dat,tapisjob.out" {
		t.Errorf("archived files: %s", names(list))
	}
	if r := e.download(sub.UUID, "result.dat"); r.code != 200 || string(r.body) != "output file\n" {
		t.Errorf("output download from archive: %d %q", r.code, r.body)
	}

	// SKIP_ON_FAIL alone still archives because archiveOnAppError defaults
	// to true; with archiveOnAppError=false the outcome is FAILED_SKIP_ARCHIVE.
	sub = e.submit(jobReq(map[string]any{"archiveSystemId": "archive", "archiveMode": "SKIP_ON_FAIL",
		"parameterSet": envVars("EXIT_CODE", "1")}))
	j := e.waitStatus(sub.UUID, StatusFailed)
	if deref(j.RemoteOutcome) != "FAILED" {
		t.Errorf("SKIP_ON_FAIL + archiveOnAppError=true: outcome %s", deref(j.RemoteOutcome))
	}
	sub = e.submit(jobReq(map[string]any{"archiveSystemId": "archive", "archiveMode": "SKIP_ON_FAIL",
		"archiveOnAppError": false, "parameterSet": envVars("EXIT_CODE", "1")}))
	j = e.waitStatus(sub.UUID, StatusFailed)
	if deref(j.RemoteOutcome) != "FAILED_SKIP_ARCHIVE" {
		t.Errorf("outcome %s", deref(j.RemoteOutcome))
	}
	if r := e.do("GET", "/v3/files/ops/archive/jobs/"+sub.UUID+"/archive", nil, e.token); r.code == 200 && len(listing(t, r.env(t))) > 0 {
		t.Errorf("FAILED_SKIP_ARCHIVE job was archived")
	}
	// Output of a skipped-archive job is read from the exec output dir.
	if r := e.download(sub.UUID, "result.dat"); r.code != 200 {
		t.Errorf("download from exec dir: %d %s", r.code, r.body)
	}

	// NEVER: nothing copied.
	sub = e.submit(jobReq(map[string]any{"archiveSystemId": "archive", "archiveMode": "NEVER"}))
	e.waitStatus(sub.UUID, StatusFinished)
	if r := e.do("GET", "/v3/files/ops/archive/jobs/"+sub.UUID+"/archive", nil, e.token); r.code == 200 && len(listing(t, r.env(t))) > 0 {
		t.Errorf("NEVER job was archived")
	}
}

func TestCancelJob(t *testing.T) {
	e := newTestEnv(t)
	e.setupZip("BATCH")
	sub := e.submit(jobReq(map[string]any{"parameterSet": envVars("SLEEP", "30")}))
	e.waitStatus(sub.UUID, StatusRunning)
	env := e.call("POST", "/v3/jobs/"+sub.UUID+"/cancel", nil, 200)
	if !strings.HasPrefix(env.Message, "JOBS_JOB_CANCEL_ACCEPTED_DETAILS") || !strings.Contains(string(env.Result), "JOBS_JOB_CANCEL_ACCEPTED") {
		t.Errorf("cancel response: %+v", env)
	}
	start := time.Now()
	j := e.waitStatus(sub.UUID, StatusCancelled, StatusFinished, StatusFailed)
	if j.Status != StatusCancelled || deref(j.Condition) != "CANCELLED_BY_USER" || j.Ended == nil ||
		!strings.HasPrefix(j.LastMessage, "JOBS_CMD_MSG_RECEIVED") {
		t.Errorf("cancelled job: %s %s %q", j.Status, deref(j.Condition), j.LastMessage)
	}
	if time.Since(start) > 10*time.Second {
		t.Errorf("cancel took %v", time.Since(start))
	}
	// The whole process group (bash and its sleep) is gone.
	pgid, _ := strconv.Atoi(deref(j.RemoteJobID))
	if pgid <= 0 {
		t.Fatalf("remoteJobId %q", deref(j.RemoteJobID))
	}
	// Killed children are reaped asynchronously (by init once reparented),
	// so give the group a moment to disappear.
	var kerr error
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if kerr = syscall.Kill(-pgid, 0); kerr == syscall.ESRCH {
			break
		}
	}
	if kerr != syscall.ESRCH {
		t.Errorf("process group %d still exists after cancel: %v", pgid, kerr)
	}
	// Cancelling a terminal job is a 409.
	r := e.do("POST", "/v3/jobs/"+sub.UUID+"/cancel", nil, e.token)
	if env := r.env(t); r.code != 409 || env.Status != "error" || !strings.HasPrefix(env.Message, "JOBSAPI_IN_TERM_STATE") {
		t.Errorf("second cancel: %d %+v", r.code, env)
	}
	// Output is not available until terminal unless allowIfRunning.
	sub2 := e.submit(jobReq(map[string]any{"parameterSet": envVars("SLEEP", "30")}))
	e.waitStatus(sub2.UUID, StatusRunning)
	if r := e.do("GET", "/v3/jobs/"+sub2.UUID+"/output/list/", nil, e.token); r.code != 400 {
		t.Errorf("output list of running job: %d", r.code)
	}
	if r := e.do("GET", "/v3/jobs/"+sub2.UUID+"/output/list/?allowIfRunning=true", nil, e.token); r.code != 200 {
		t.Errorf("output list allowIfRunning: %d %s", r.code, r.body)
	}
	e.call("POST", "/v3/jobs/"+sub2.UUID+"/cancel", nil, 200)
	e.waitStatus(sub2.UUID, StatusCancelled)
}

func TestMaxMinutesTimeout(t *testing.T) {
	e := newTestEnv(t, func(c *Config) { c.MinuteDuration = 300 * time.Millisecond })
	e.setupZip("BATCH")
	sub := e.submit(jobReq(map[string]any{"maxMinutes": 1, "parameterSet": envVars("SLEEP", "30")}))
	j := e.waitStatus(sub.UUID, StatusFinished, StatusFailed, StatusCancelled)
	if j.Status != StatusFailed || deref(j.Condition) != "SCHEDULER_TIMEOUT" ||
		!strings.Contains(j.LastMessage, `ended with remote status "TIMEOUT"`) {
		t.Errorf("batch timeout: %s %s %q", j.Status, deref(j.Condition), j.LastMessage)
	}
	if !slices.Contains(e.history(sub.UUID), StatusArchiving) {
		t.Errorf("batch timeout skipped archiving")
	}

	// FORK: the Tapis monitor fails the job directly from RUNNING.
	e.call("POST", "/v3/apps", map[string]any{"id": "forker", "version": "1.0", "runtime": "ZIP", "jobType": "FORK",
		"containerImage": "tapis://storage/apps/runner.zip", "jobAttributes": map[string]any{"execSystemId": "hpc"}}, 201)
	sub = e.submit(map[string]any{"name": "f", "appId": "forker", "appVersion": "1.0", "maxMinutes": 1,
		"parameterSet": envVars("SLEEP", "30")})
	j = e.waitStatus(sub.UUID, StatusFinished, StatusFailed, StatusCancelled)
	if j.Status != StatusFailed || deref(j.Condition) != "JOB_EXECUTION_MONITORING_TIMEOUT" ||
		j.LastMessage != "JOBS_EARLY_TERMINATION Job terminated by Tapis because: TIME_EXPIRED" {
		t.Errorf("fork timeout: %s %s %q", j.Status, deref(j.Condition), j.LastMessage)
	}
	if hist := e.history(sub.UUID); slices.Contains(hist, StatusArchiving) {
		t.Errorf("fork timeout archived: %v", hist)
	}
}

func TestSubmitValidation(t *testing.T) {
	e := newTestEnv(t)
	e.setupZip("BATCH")
	cases := []struct {
		name string
		body any
		code int
		msg  string
	}{
		{"missing appVersion", map[string]any{"name": "x", "appId": "runner"}, 400, "TAPIS_JSON_VALIDATION_ERROR"},
		{"unknown field", jobReq(map[string]any{"bogus": 1}), 400, "TAPIS_JSON_VALIDATION_ERROR"},
		{"no such app", map[string]any{"name": "x", "appId": "nope", "appVersion": "1"}, 404, "TAPIS_APPCLIENT_NOT_FOUND"},
		{"shell metachar in appArgs", jobReq(map[string]any{"parameterSet": map[string]any{"appArgs": []map[string]any{{"arg": "a; rm -rf /"}}}}), 400, "JOBS_INVALID_INPUT_CHARACTERS"},
		{"control char in appArgs", jobReq(map[string]any{"parameterSet": map[string]any{"appArgs": []map[string]any{{"arg": "a\tb"}}}}), 400, "JOBS_INVALID_INPUT_CHARACTERS"},
		{"_tapis env var", jobReq(map[string]any{"parameterSet": envVars("_tapisX", "1")}), 400, "JOBS_INVALID_ENV_VAR_NAME"},
		{"dotdot dir", jobReq(map[string]any{"execSystemOutputDir": "/a/../b"}), 400, "TAPIS_PROHIBITED_DIR_PATTERN"},
		{"bad queue", jobReq(map[string]any{"execSystemLogicalQueue": "nope"}), 400, "JOBS_INVALID_LOGICAL_QUEUE"},
		{"unknown macro in dir", jobReq(map[string]any{"execSystemOutputDir": "/x/${Nope}"}), 400, "TAPIS_MACRO_MISSING_VALUE"},
		{"bad archiveMode", jobReq(map[string]any{"archiveMode": "SOMETIMES"}), 400, "TAPIS_JSON_VALIDATION_ERROR"},
		{"other owner", jobReq(map[string]any{"owner": "other"}), 403, "JOBS_INVALID_OWNER"},
	}
	for _, c := range cases {
		r := e.do("POST", "/v3/jobs/submit", c.body, e.token)
		env := r.env(t)
		if r.code != c.code || env.Status != "error" || !strings.HasPrefix(env.Message, c.msg) {
			t.Errorf("%s: HTTP %d %s %q", c.name, r.code, env.Status, env.Message)
		}
	}

	// DOCKER + BATCH is accepted at submit and fails before leaving PENDING.
	e.call("POST", "/v3/apps", map[string]any{"id": "dock", "version": "1", "runtime": "DOCKER", "jobType": "BATCH",
		"containerImage": "ubuntu:24.04", "jobAttributes": map[string]any{"execSystemId": "hpc"}}, 201)
	sub := e.submit(map[string]any{"name": "d", "appId": "dock", "appVersion": "1"})
	j := e.waitStatus(sub.UUID, StatusFailed, StatusFinished)
	if deref(j.Condition) != "JOB_INVALID_DEFINITION" || !strings.Contains(j.LastMessage, `JOBS_UNSUPPORTED_APP_RUNTIME JobLauncherFactory does not support the "SLURM(DOCKER)" application runtime.`) {
		t.Errorf("docker batch: %s %q", deref(j.Condition), j.LastMessage)
	}
	if hist := e.history(sub.UUID); !slices.Equal(hist, []string{StatusPending, StatusFailed}) {
		t.Errorf("docker batch history %v", hist)
	}
	// SINGULARITY is accepted but the mock cannot run it.
	e.call("POST", "/v3/apps", map[string]any{"id": "sing", "version": "1", "runtime": "SINGULARITY", "runtimeOptions": []string{"SINGULARITY_RUN"},
		"containerImage": "docker://ubuntu:24.04", "jobAttributes": map[string]any{"execSystemId": "hpc"}}, 201)
	sub = e.submit(map[string]any{"name": "s", "appId": "sing", "appVersion": "1"})
	j = e.waitStatus(sub.UUID, StatusFailed, StatusFinished)
	if deref(j.Condition) != "JOB_UNABLE_TO_STAGE_JOB" || !strings.Contains(j.LastMessage, "MINITAPIS_UNSUPPORTED_RUNTIME") {
		t.Errorf("singularity: %s %q", deref(j.Condition), j.LastMessage)
	}
	// A missing input fails staging.
	sub = e.submit(jobReq(map[string]any{"fileInputs": []map[string]any{{"sourceUrl": "tapis://storage/inputs/missing.txt"}}}))
	j = e.waitStatus(sub.UUID, StatusFailed, StatusFinished)
	if deref(j.Condition) != "JOB_UNABLE_TO_STAGE_INPUTS" || !strings.HasPrefix(j.LastMessage, "JOBS_WORKER_PROCESSING_ERROR") {
		t.Errorf("missing input: %s %q", deref(j.Condition), j.LastMessage)
	}
}

func TestMacrosHostEvalAndZipSources(t *testing.T) {
	scratch := "/scratch/" + testUser
	e := newTestEnv(t, func(c *Config) {
		c.LookupEnv = func(k string) (string, bool) {
			if k == "SCRATCH" {
				return scratch, true
			}
			return "", false
		}
	})
	sys := execSystem("hpc", "hpc-host", "/")
	sys["jobWorkingDir"] = "HOST_EVAL($SCRATCH)/tapis"
	e.call("POST", "/v3/systems", sys, 201)
	e.call("POST", "/v3/systems", storageSystem("storage", "store-host"), 201)

	// containerImage as an absolute path on the exec host (not relative to
	// rootDir), packaged as a .tgz.
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	tw.WriteHeader(&tar.Header{Name: "bin/run.sh", Mode: 0o644, Size: int64(len(appScript))})
	tw.Write([]byte(appScript))
	manifest := "# comment\ntapisjob_executable=bin/run.sh\n"
	tw.WriteHeader(&tar.Header{Name: "tapisjob.manifest", Mode: 0o644, Size: int64(len(manifest))})
	tw.Write([]byte(manifest))
	tw.Close()
	gz.Close()
	appPath := e.srv.HostPath("hpc-host", "/opt/apps/runner.tgz")
	os.MkdirAll(filepath.Dir(appPath), 0o755)
	os.WriteFile(appPath, buf.Bytes(), 0o644)

	e.call("POST", "/v3/apps", map[string]any{"id": "runner", "version": "1.0", "runtime": "ZIP", "jobType": "FORK",
		"containerImage": "/opt/apps/runner.tgz",
		"jobAttributes": map[string]any{"execSystemId": "hpc", "execSystemOutputDir": "${JobWorkingDir}/out/${JobName}-${JobUUID}",
			"parameterSet": map[string]any{"appArgs": []map[string]any{
				{"name": "fixed", "arg": "--fixed", "inputMode": "FIXED"},
				{"name": "dflt", "arg": "--default", "inputMode": "INCLUDE_BY_DEFAULT"},
				{"name": "demand", "arg": "--demand", "inputMode": "INCLUDE_ON_DEMAND"},
			}}}}, 201)
	sub := e.submit(jobReq(map[string]any{"name": "mac", "parameterSet": map[string]any{"appArgs": []map[string]any{
		{"name": "dflt", "include": false, "arg": "x"},
		{"name": "demand", "arg": "--demand=${Nodes}"},
		{"arg": "${AppId}"},
	}}}))
	if sub.ExecSystemExecDir != scratch+"/tapis/jobs/"+sub.UUID || sub.ExecSystemOutputDir != scratch+"/tapis/out/mac-"+sub.UUID {
		t.Errorf("HOST_EVAL dirs: %s %s", sub.ExecSystemExecDir, sub.ExecSystemOutputDir)
	}
	j := e.waitStatus(sub.UUID, StatusFinished, StatusFailed)
	if j.Status != StatusFinished {
		t.Fatalf("job %s: %s", j.Status, j.LastMessage)
	}
	r := e.download(sub.UUID, "tapisjob.out")
	out := string(r.body)
	if !strings.Contains(out, "argc=3\narg=--fixed\narg=--demand=1\narg=runner\n") {
		t.Errorf("app args (FIXED, INCLUDE_BY_DEFAULT excluded, ON_DEMAND included, macros):\n%s", out)
	}

	// Fixed args cannot be overridden.
	r = e.do("POST", "/v3/jobs/submit", jobReq(map[string]any{"parameterSet": map[string]any{"appArgs": []map[string]any{{"name": "fixed", "arg": "--other"}}}}), e.token)
	if r.code != 400 {
		t.Errorf("override FIXED arg: %d", r.code)
	}

	// http(s) inputs and archives.
	hs := http.NewServeMux()
	zipData, _ := BuildZip(map[string]string{"tapisjob_app.sh": appScript})
	hs.HandleFunc("/runner.zip", func(w http.ResponseWriter, r *http.Request) { w.Write(zipData) })
	hs.HandleFunc("/input.txt", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("web-input\n")) })
	web := newHTTPServer(t, hs)
	e.call("POST", "/v3/apps", map[string]any{"id": "web", "version": "1", "runtime": "ZIP", "containerImage": web + "/runner.zip",
		"jobAttributes": map[string]any{"execSystemId": "hpc"}}, 201)
	sub = e.submit(map[string]any{"name": "w", "appId": "web", "appVersion": "1",
		"fileInputs": []map[string]any{{"sourceUrl": web + "/input.txt", "envKey": "IN1"}}})
	j = e.waitStatus(sub.UUID, StatusFinished, StatusFailed)
	if j.Status != StatusFinished {
		t.Fatalf("web job %s: %s", j.Status, j.LastMessage)
	}
	if out := string(e.download(sub.UUID, "tapisjob.out").body); !strings.Contains(out, "web-input") {
		t.Errorf("http input not staged:\n%s", out)
	}
}

func TestBlockJobAndFaults(t *testing.T) {
	e := newTestEnv(t)
	e.setupZip("BATCH")
	sub := e.submit(jobReq(map[string]any{"parameterSet": envVars("SLEEP", "1")}))
	e.waitStatus(sub.UUID, StatusRunning)
	if err := e.srv.BlockJob(sub.UUID, 200*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	j := e.waitStatus(sub.UUID, StatusBlocked)
	if j.BlockedCount != 1 {
		t.Errorf("blockedCount = %d", j.BlockedCount)
	}
	j = e.waitStatus(sub.UUID, StatusFinished, StatusFailed)
	if j.Status != StatusFinished {
		t.Errorf("after block: %s %s", j.Status, j.LastMessage)
	}
	hist := e.history(sub.UUID)
	i := slices.Index(hist, StatusBlocked)
	if i < 0 || hist[i-1] != StatusRunning || hist[i+1] != StatusRunning {
		t.Errorf("history around BLOCKED: %v", hist)
	}

	// Fault injection: the next two GETs under /v3/jobs/ fail.
	e.srv.InjectFault(Fault{PathPrefix: "/v3/jobs/", Method: "GET", Count: 2, Status: http.StatusBadGateway, Body: "<html>bad gateway</html>"})
	for i := 0; i < 2; i++ {
		if r := e.do("GET", "/v3/jobs/"+sub.UUID, nil, e.token); r.code != 502 || string(r.body) != "<html>bad gateway</html>" {
			t.Errorf("fault %d: %d %s", i, r.code, r.body)
		}
	}
	if r := e.do("GET", "/v3/jobs/"+sub.UUID, nil, e.token); r.code != 200 {
		t.Errorf("after faults: %d", r.code)
	}
	e.srv.InjectFault(Fault{PathPrefix: "/v3/oauth2/tokens", Status: 500})
	if r := e.do("POST", "/v3/oauth2/tokens", map[string]string{"username": testUser, "password": testPass, "grant_type": "password"}, ""); r.code != 500 {
		t.Errorf("token fault: %d", r.code)
	}
}

func TestJobHelpersSubmitJSON(t *testing.T) {
	e := newTestEnv(t)
	e.setupZip("FORK")
	uuid, err := e.srv.SubmitJobJSON(testUser, []byte(`{"name":"h","appId":"runner","appVersion":"1.0"}`))
	if err != nil {
		t.Fatal(err)
	}
	e.waitStatus(uuid, StatusFinished)
	if j, ok := e.srv.GetJob(uuid); !ok || j.Status != StatusFinished {
		t.Errorf("GetJob: %v %+v", ok, j)
	}
}

func TestJobSearch(t *testing.T) {
	e := newTestEnv(t)
	e.setupZip("BATCH")
	a := e.submit(jobReq(map[string]any{"tags": []string{"htcondor", "htcondor-key-aaa"}})).UUID
	b := e.submit(jobReq(map[string]any{"tags": []string{"htcondor", "htcondor-key-bbb"}})).UUID
	uuids := func(q string) string {
		env := e.call("GET", "/v3/jobs/search?"+q, nil, 200)
		var l []struct{ UUID string }
		if err := json.Unmarshal(env.Result, &l); err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, j := range l {
			out = append(out, j.UUID)
		}
		slices.Sort(out)
		return strings.Join(out, ",")
	}
	both := []string{a, b}
	slices.Sort(both)
	if got := uuids("tags.contains=htcondor-key-aaa"); got != a {
		t.Errorf("tags.contains: %s", got)
	}
	if got := uuids("uuid.in=" + a + "," + b); got != strings.Join(both, ",") {
		t.Errorf("uuid.in: %s", got)
	}
	if got := uuids("tags.contains=htcondor-key-aaa&status.nin=FINISHED,CANCELLED,FAILED&uuid.eq=" + b); got != "" {
		t.Errorf("conditions are ANDed: %s", got)
	}
	e.call("GET", "/v3/jobs/search?bogus.eq=1", nil, 400)
	e.call("GET", "/v3/jobs/search?tags.eq=x", nil, 400)
}
