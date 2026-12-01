package minitapis

import (
	"bytes"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const (
	testUser = "testuser"
	testPass = "testpass"
)

// appScript is the tapisjob_app.sh used by most job tests. Its behavior is
// steered by env variables set in the job's parameterSet.
const appScript = `#!/bin/bash
echo "argc=$#"
for a in "$@"; do echo "arg=$a"; done
echo "job=$_tapisJobUUID"
echo "in1=$IN1"
if [ -n "$IN1" ]; then cat "$_tapisExecSystemInputDir/$IN1"; fi
echo "greeting=$GREETING"
echo "pwd=$(pwd)"
echo "workdir=$_tapisJobWorkingDir"
if [ -n "$SLEEP" ]; then sleep "$SLEEP"; fi
if [ -n "$WRITE_EXITCODE" ]; then echo "$WRITE_EXITCODE" > "$_tapisExecSystemOutputDir/tapisjob.exitcode"; fi
echo "output file" > "$_tapisExecSystemOutputDir/result.dat"
exit ${EXIT_CODE:-0}
`

type testEnv struct {
	t     *testing.T
	srv   *Server
	hs    *httptest.Server
	token string
}

func newTestEnv(t *testing.T, mutate ...func(*Config)) *testEnv {
	t.Helper()
	cfg := Config{
		DataDir:        t.TempDir(),
		Users:          map[string]string{testUser: testPass, "other": "otherpass"},
		StepDelay:      5 * time.Millisecond,
		MinuteDuration: time.Minute,
	}
	for _, m := range mutate {
		m(&cfg)
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewServer(srv)
	t.Cleanup(func() {
		hs.Close()
		srv.Close()
	})
	e := &testEnv{t: t, srv: srv, hs: hs}
	e.token = e.login(testUser, testPass)
	return e
}

type envelope struct {
	Status   string          `json:"status"`
	Message  string          `json:"message"`
	Result   json.RawMessage `json:"result"`
	Version  string          `json:"version"`
	Metadata json.RawMessage `json:"metadata"`
}

type resp struct {
	code int
	body []byte
	hdr  http.Header
}

func (r resp) env(t *testing.T) envelope {
	t.Helper()
	var e envelope
	if err := json.Unmarshal(r.body, &e); err != nil {
		t.Fatalf("response is not a JSON envelope (HTTP %d): %v\n%s", r.code, err, r.body)
	}
	return e
}

func (e *testEnv) do(method, path string, body any, token string) resp {
	e.t.Helper()
	var rdr io.Reader
	ct := ""
	switch b := body.(type) {
	case nil:
	case string:
		rdr = strings.NewReader(b)
		ct = "application/json"
	case []byte:
		rdr = bytes.NewReader(b)
		ct = "application/json"
	default:
		raw, err := json.Marshal(b)
		if err != nil {
			e.t.Fatal(err)
		}
		rdr = bytes.NewReader(raw)
		ct = "application/json"
	}
	req, err := http.NewRequest(method, e.hs.URL+path, rdr)
	if err != nil {
		e.t.Fatal(err)
	}
	if ct != "" {
		req.Header.Set("Content-Type", ct)
	}
	if token != "" {
		req.Header.Set("X-Tapis-Token", token)
	}
	return e.send(req)
}

func (e *testEnv) send(req *http.Request) resp {
	e.t.Helper()
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	return resp{code: res.StatusCode, body: b, hdr: res.Header}
}

// call performs an authenticated request and requires the given HTTP code.
func (e *testEnv) call(method, path string, body any, wantCode int) envelope {
	e.t.Helper()
	r := e.do(method, path, body, e.token)
	if r.code != wantCode {
		e.t.Fatalf("%s %s: HTTP %d, want %d\n%s", method, path, r.code, wantCode, r.body)
	}
	return r.env(e.t)
}

func (e *testEnv) login(user, pass string) string {
	e.t.Helper()
	r := e.do("POST", "/v3/oauth2/tokens", map[string]string{"username": user, "password": pass, "grant_type": "password"}, "")
	if r.code != 200 {
		e.t.Fatalf("login: HTTP %d %s", r.code, r.body)
	}
	var out struct {
		Result struct {
			AccessToken struct {
				AccessToken string `json:"access_token"`
			} `json:"access_token"`
		} `json:"result"`
	}
	if err := json.Unmarshal(r.body, &out); err != nil {
		e.t.Fatal(err)
	}
	return out.Result.AccessToken.AccessToken
}

func (e *testEnv) upload(sys, path string, data []byte) resp {
	e.t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	fw, err := mw.CreateFormFile("file", "ignored-name")
	if err != nil {
		e.t.Fatal(err)
	}
	fw.Write(data)
	mw.Close()
	req, _ := http.NewRequest("POST", e.hs.URL+"/v3/files/ops/"+sys+"/"+path, &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("X-Tapis-Token", e.token)
	return e.send(req)
}

// execSystem returns a LINUX exec system definition (FORK + Slurm batch).
func execSystem(id, host, rootDir string) map[string]any {
	return map[string]any{
		"id": id, "systemType": "LINUX", "host": host, "defaultAuthnMethod": "PKI_KEYS",
		"rootDir": rootDir, "canExec": true, "jobWorkingDir": "workdir",
		"jobRuntimes": []map[string]any{{"runtimeType": "ZIP"}},
		"canRunBatch": true, "batchScheduler": "SLURM",
		"batchLogicalQueues": []map[string]any{{"name": "normal", "hpcQueueName": "debug", "maxMinutes": 60}},
	}
}

func storageSystem(id, host string) map[string]any {
	return map[string]any{
		"id": id, "systemType": "LINUX", "host": host, "defaultAuthnMethod": "PKI_KEYS",
		"rootDir": "/data", "canExec": false,
	}
}

// setupZip creates an exec system, a storage system, uploads the app zip
// and an input file, and registers a ZIP app of the given job type.
func (e *testEnv) setupZip(jobType string) {
	e.t.Helper()
	e.call("POST", "/v3/systems", execSystem("hpc", "hpc-host", "/"), 201)
	e.call("POST", "/v3/systems", storageSystem("storage", "store-host"), 201)
	zipData, err := BuildZip(map[string]string{"tapisjob_app.sh": appScript})
	if err != nil {
		e.t.Fatal(err)
	}
	if r := e.upload("storage", "apps/runner.zip", zipData); r.code != 200 {
		e.t.Fatalf("upload zip: %d %s", r.code, r.body)
	}
	if r := e.upload("storage", "inputs/in.txt", []byte("input-contents\n")); r.code != 200 {
		e.t.Fatalf("upload input: %d %s", r.code, r.body)
	}
	e.call("POST", "/v3/apps", map[string]any{
		"id": "runner", "version": "1.0", "runtime": "ZIP", "jobType": jobType,
		"containerImage": "tapis://storage/apps/runner.zip",
		"jobAttributes": map[string]any{
			"execSystemId": "hpc",
			"parameterSet": map[string]any{
				"envVariables": []map[string]any{{"key": "GREETING", "value": "from app"}},
			},
		},
	}, 201)
}

func (e *testEnv) submit(req map[string]any) Job {
	e.t.Helper()
	env := e.call("POST", "/v3/jobs/submit", req, 200)
	if !strings.HasPrefix(env.Message, "JOBS_CREATED ") {
		e.t.Fatalf("submit message = %q", env.Message)
	}
	var j Job
	if err := json.Unmarshal(env.Result, &j); err != nil {
		e.t.Fatal(err)
	}
	return j
}

func (e *testEnv) getJob(uuid string) Job {
	e.t.Helper()
	env := e.call("GET", "/v3/jobs/"+uuid, nil, 200)
	var j Job
	if err := json.Unmarshal(env.Result, &j); err != nil {
		e.t.Fatal(err)
	}
	return j
}

// waitStatus polls until the job reaches one of the wanted statuses.
func (e *testEnv) waitStatus(uuid string, want ...string) Job {
	e.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		j := e.getJob(uuid)
		for _, w := range want {
			if j.Status == w {
				return j
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	j := e.getJob(uuid)
	e.t.Fatalf("job %s stuck in %s (%s), want %v", uuid, j.Status, j.LastMessage, want)
	return j
}

func (e *testEnv) history(uuid string) []string {
	e.t.Helper()
	env := e.call("GET", "/v3/jobs/"+uuid+"/history", nil, 200)
	var hist []historyEvent
	if err := json.Unmarshal(env.Result, &hist); err != nil {
		e.t.Fatal(err)
	}
	var out []string
	for _, h := range hist {
		out = append(out, h.EventDetail)
	}
	return out
}

func (e *testEnv) download(uuid, p string) resp {
	e.t.Helper()
	return e.do("GET", "/v3/jobs/"+uuid+"/output/download/"+p, nil, e.token)
}

func jobReq(extra map[string]any) map[string]any {
	req := map[string]any{"name": "test-job", "appId": "runner", "appVersion": "1.0"}
	for k, v := range extra {
		req[k] = v
	}
	return req
}

func envVars(kv ...string) map[string]any {
	var list []map[string]any
	for i := 0; i+1 < len(kv); i += 2 {
		list = append(list, map[string]any{"key": kv[i], "value": kv[i+1]})
	}
	return map[string]any{"envVariables": list}
}

func deref(p *string) string {
	if p == nil {
		return "<nil>"
	}
	return *p
}

func newHTTPServer(t *testing.T, h http.Handler) string {
	t.Helper()
	hs := httptest.NewServer(h)
	t.Cleanup(hs.Close)
	return hs.URL
}
