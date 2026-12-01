package minitapis

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

const yamlSeed = `
# minitapis seed config
tenant: dev
users:
  alice: alicepw
  bob: "bob: pw"   # quoted, contains ": "
systems:
  - id: hpc
    systemType: LINUX
    host: hpc-host
    defaultAuthnMethod: PKI_KEYS
    rootDir: /
    canExec: true
    jobWorkingDir: workdir
    jobRuntimes: [{runtimeType: ZIP}]
    canRunBatch: true
    batchScheduler: SLURM
    batchLogicalQueues:
      - name: normal
        hpcQueueName: debug
        maxMinutes: 60
  - id: storage
    systemType: LINUX
    host: store-host
    defaultAuthnMethod: PKI_KEYS
    rootDir: /data
    canExec: false
apps:
  - id: runner
    version: "1.0"
    runtime: ZIP
    jobType: BATCH
    containerImage: tapis://storage/apps/runner.zip
    jobAttributes:
      execSystemId: hpc
      parameterSet:
        envVariables:
          - {key: GREETING, value: "hi there"}
files:
  - system: storage
    path: apps/runner.zip
    zip:
      tapisjob_app.sh: |
        #!/bin/bash
        echo "hello $GREETING"
  - system: storage
    path: inputs/readme.txt
    content: |-
      line one
      line two
    mode: "0600"
`

func TestYAMLSubset(t *testing.T) {
	v, err := parseYAML(`
a: 1
b: [x, "y z", 3.5, true, null]
c:
  - k: v
    n: 2
  - plain
  -
    nested: {p: q, r: [1, 2]}
d: |
  keep
    indent
e: 'it''s'
f: ~
g: "esc\tape"
h:
- same-indent list
`)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"a": int64(1),
		"b": []any{"x", "y z", 3.5, true, nil},
		"c": []any{map[string]any{"k": "v", "n": int64(2)}, "plain", map[string]any{"nested": map[string]any{"p": "q", "r": []any{int64(1), int64(2)}}}},
		"d": "keep\n  indent\n",
		"e": "it's",
		"f": nil,
		"g": "esc\tape",
		"h": []any{"same-indent list"},
	}
	if !reflect.DeepEqual(v, want) {
		got, _ := json.MarshalIndent(v, "", " ")
		t.Errorf("parsed:\n%s", got)
	}
	for _, bad := range []string{"a: [1, 2", "a: 1\n   b: 2", "- a\nb: c", "\tkey: v"} {
		if _, err := parseYAML(bad); err == nil {
			t.Errorf("expected error for %q", bad)
		}
	}
}

func TestSeedYAMLAndJobRun(t *testing.T) {
	seed, err := ParseSeed([]byte(yamlSeed))
	if err != nil {
		t.Fatal(err)
	}
	if seed.Tenant != "dev" || seed.Users["bob"] != "bob: pw" || len(seed.Systems) != 2 || len(seed.Apps) != 1 || len(seed.Files) != 2 {
		t.Fatalf("seed = %+v", seed)
	}
	e := newTestEnv(t)
	if err := e.srv.ApplySeed(seed); err != nil {
		t.Fatal(err)
	}
	e.token = e.login("alice", "alicepw")
	var sys System
	json.Unmarshal(e.call("GET", "/v3/systems/hpc", nil, 200).Result, &sys)
	if sys.Owner != "alice" || len(sys.BatchLogicalQueues) != 1 || sys.BatchLogicalQueues[0].MaxMinutes != 60 {
		t.Errorf("seeded system = %+v", sys)
	}
	root, _ := e.srv.SystemRoot("storage")
	fi, err := os.Stat(filepath.Join(root, "inputs", "readme.txt"))
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Errorf("seeded file: %v %v", fi, err)
	}
	if b, _ := os.ReadFile(filepath.Join(root, "inputs", "readme.txt")); string(b) != "line one\nline two" {
		t.Errorf("seeded content %q", b)
	}
	sub := e.submit(map[string]any{"name": "s", "appId": "runner", "appVersion": "1.0"})
	j := e.waitStatus(sub.UUID, StatusFinished, StatusFailed)
	if j.Status != StatusFinished {
		t.Fatalf("seeded job: %s %s", j.Status, j.LastMessage)
	}
	if out := string(e.download(sub.UUID, "tapisjob.out").body); out != "hello hi there\n" {
		t.Errorf("output %q", out)
	}
}

func TestSeedJSON(t *testing.T) {
	seed, err := ParseSeed([]byte(`{"users":{"u":"p"},"systems":[{"id":"s","systemType":"LINUX","host":"h","defaultAuthnMethod":"PASSWORD","rootDir":"/","canExec":false}],
	  "files":[{"system":"s","path":"/a/b.txt","contentBase64":"aGk="}]}`))
	if err != nil {
		t.Fatal(err)
	}
	e := newTestEnv(t)
	if err := e.srv.ApplySeed(seed); err != nil {
		t.Fatal(err)
	}
	root, _ := e.srv.SystemRoot("s")
	if b, _ := os.ReadFile(filepath.Join(root, "a", "b.txt")); string(b) != "hi" {
		t.Errorf("content %q", b)
	}
	if _, err := ParseSeed([]byte(`{"userz":{}}`)); err == nil || !strings.Contains(err.Error(), "userz") {
		t.Errorf("unknown seed key accepted: %v", err)
	}
	bad, _ := ParseSeed([]byte(`{"systems":[{"id":"s2","systemType":"LINUX","host":"h","defaultAuthnMethod":"PASSWORD","canExec":true,"rootDir":"/"}]}`))
	if err := e.srv.ApplySeed(bad); err == nil {
		t.Errorf("invalid seeded system accepted")
	}
}
