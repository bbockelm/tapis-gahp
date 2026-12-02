package minitapis

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func listing(t *testing.T, env envelope) []FileInfo {
	t.Helper()
	var list []FileInfo
	if err := json.Unmarshal(env.Result, &list); err != nil {
		t.Fatalf("listing: %v: %s", err, env.Result)
	}
	return list
}

func names(list []FileInfo) string {
	var n []string
	for _, f := range list {
		n = append(n, f.Name)
	}
	return strings.Join(n, ",")
}

func TestSystemsAndApps(t *testing.T) {
	e := newTestEnv(t)
	env := e.call("POST", "/v3/systems", execSystem("hpc", "hpc-host", "/home/${apiUserId}"), 201)
	var res map[string]string
	json.Unmarshal(env.Result, &res)
	if !strings.HasSuffix(res["url"], "/v3/systems/hpc") || !strings.HasPrefix(env.Message, "SYSAPI_CREATED") {
		t.Errorf("create system: %+v %v", env, res)
	}
	if r := e.do("POST", "/v3/systems", execSystem("hpc", "hpc-host", "/"), e.token); r.code != 409 {
		t.Errorf("duplicate system: %d", r.code)
	}
	env = e.call("GET", "/v3/systems/hpc", nil, 200)
	var sys System
	json.Unmarshal(env.Result, &sys)
	if sys.RootDir != "/home/"+testUser || sys.EffectiveUserID != testUser || sys.Owner != testUser || !sys.CanExec {
		t.Errorf("system = %+v", sys)
	}
	// Missing system: ApiExceptionMapper body with the reason phrase as status.
	r := e.do("GET", "/v3/systems/nope", nil, e.token)
	if env := r.env(t); r.code != 404 || env.Status != "Not Found" || !strings.HasPrefix(env.Message, "SYSAPI_NOT_FOUND") {
		t.Errorf("missing system: %d %+v", r.code, env)
	}
	// canExec without jobWorkingDir is rejected.
	bad := execSystem("bad", "h", "/")
	delete(bad, "jobWorkingDir")
	if r := e.do("POST", "/v3/systems", bad, e.token); r.code != 400 {
		t.Errorf("system without jobWorkingDir: %d %s", r.code, r.body)
	}

	// Apps: containerImage is required even for ZIP; ZIP images must be
	// absolute paths or URLs.
	if r := e.do("POST", "/v3/apps", map[string]any{"id": "a", "version": "1", "runtime": "ZIP"}, e.token); r.code != 400 {
		t.Errorf("app without containerImage: %d", r.code)
	}
	if r := e.do("POST", "/v3/apps", map[string]any{"id": "a", "version": "1", "runtime": "ZIP", "containerImage": "relative.zip"}, e.token); r.code != 400 {
		t.Errorf("ZIP app with relative image: %d", r.code)
	}
	e.call("POST", "/v3/apps", map[string]any{"id": "a", "version": "1", "runtime": "ZIP", "containerImage": "/opt/a.zip"}, 201)
	e.call("POST", "/v3/apps", map[string]any{"id": "a", "version": "2", "runtime": "ZIP", "containerImage": "https://example.com/a.zip"}, 201)
	if r := e.do("POST", "/v3/apps", map[string]any{"id": "a", "version": "2", "containerImage": "x"}, e.token); r.code != 409 {
		t.Errorf("duplicate app version: %d", r.code)
	}
	var app App
	json.Unmarshal(e.call("GET", "/v3/apps/a", nil, 200).Result, &app)
	if app.Version != "2" || app.JobType != "FORK" || *app.JobAttributes.MaxMinutes != 10 {
		t.Errorf("latest app = %+v", app)
	}
	json.Unmarshal(e.call("GET", "/v3/apps/a/1", nil, 200).Result, &app)
	if app.Version != "1" {
		t.Errorf("app v1 = %+v", app)
	}
	if r := e.do("GET", "/v3/apps/a/9", nil, e.token); r.code != 404 {
		t.Errorf("missing app version: %d", r.code)
	}
}

func TestFileOps(t *testing.T) {
	e := newTestEnv(t)
	e.call("POST", "/v3/systems", storageSystem("st", "store"), 201)

	// mkdir is idempotent; ".." is rejected by bean validation.
	e.call("POST", "/v3/files/ops/st", map[string]string{"path": "a/b/c"}, 200)
	e.call("POST", "/v3/files/ops/st", map[string]string{"path": "/a/b/c/"}, 200)
	if env := e.call("POST", "/v3/files/ops/st", map[string]string{"path": "a/../../x"}, 400); env.Status != "error" {
		t.Errorf("mkdir ..: %+v", env)
	}

	// Upload creates parents; the multipart filename is ignored.
	if r := e.upload("st", "x/y/z/file.txt", []byte("hello world")); r.code != 200 {
		t.Fatalf("upload: %d %s", r.code, r.body)
	} else if env := r.env(t); !strings.HasPrefix(env.Message, "FAPI_OP_COMPLETE") || string(env.Result) != "null" {
		t.Errorf("upload envelope: %+v", env)
	}
	e.upload("st", "x/y/z/B.txt", []byte("b"))
	e.upload("st", "x/y/z/c.txt", []byte("c"))

	list := listing(t, e.call("GET", "/v3/files/ops/st/x/y/z", nil, 200))
	if names(list) != "B.txt,c.txt,file.txt" {
		t.Errorf("listing order: %s", names(list))
	}
	f := list[2]
	if f.Size != 11 || f.Type != "file" || f.Path != "x/y/z/file.txt" || f.URL != "tapis://st/x/y/z/file.txt" ||
		f.MimeType == nil || *f.MimeType != "text/plain" || len(f.NativePermissions) != 9 || f.Owner == "" {
		t.Errorf("file info = %+v", f)
	}
	// Listing a file returns that single entry.
	list = listing(t, e.call("GET", "/v3/files/ops/st/x/y/z/file.txt", nil, 200))
	if len(list) != 1 || list[0].Name != "file.txt" || list[0].Path != "x/y/z/file.txt" {
		t.Errorf("file listing = %+v", list)
	}
	// limit/offset.
	list = listing(t, e.call("GET", "/v3/files/ops/st/x/y/z?limit=1&offset=1", nil, 200))
	if names(list) != "c.txt" {
		t.Errorf("paged listing: %s", names(list))
	}
	// Root listing, with and without trailing slash; dirs typed "dir".
	for _, p := range []string{"/v3/files/ops/st", "/v3/files/ops/st/", "/v3/files/ops/st//"} {
		list = listing(t, e.call("GET", p, nil, 200))
		if names(list) != "a,x" || list[0].Type != "dir" || list[0].Path != "a" {
			t.Errorf("%s: %+v", p, list)
		}
	}
	// recurse
	list = listing(t, e.call("GET", "/v3/files/ops/st/x?recurse=true", nil, 200))
	if len(list) != 5 {
		t.Errorf("recursive listing: %s", names(list))
	}

	// Download raw bytes.
	r := e.do("GET", "/v3/files/content/st/x/y/z/file.txt", nil, e.token)
	if r.code != 200 || string(r.body) != "hello world" || r.hdr.Get("Content-Type") != "application/octet-stream" {
		t.Errorf("download: %d %q %v", r.code, r.body, r.hdr)
	}
	// Directory download is a zip.
	r = e.do("GET", "/v3/files/content/st/x", nil, e.token)
	zr, err := zip.NewReader(bytes.NewReader(r.body), int64(len(r.body)))
	if err != nil {
		t.Fatalf("dir download not a zip: %v", err)
	}
	found := false
	for _, zf := range zr.File {
		found = found || zf.Name == "x/y/z/file.txt"
	}
	if !found {
		t.Errorf("zip entries missing x/y/z/file.txt")
	}

	// Not found: 404 with the mapper's reason-phrase status.
	r = e.do("GET", "/v3/files/ops/st/nope", nil, e.token)
	if env := r.env(t); r.code != 404 || env.Status != "Not Found" {
		t.Errorf("missing path: %d %+v", r.code, env)
	}
	if r := e.do("GET", "/v3/files/ops/nosys/x", nil, e.token); r.code != 404 {
		t.Errorf("missing system: %d", r.code)
	}

	// Recursive delete.
	e.call("DELETE", "/v3/files/ops/st/x", nil, 200)
	if r := e.do("GET", "/v3/files/ops/st/x", nil, e.token); r.code != 404 {
		t.Errorf("deleted dir still listed: %d", r.code)
	}
	if r := e.do("DELETE", "/v3/files/ops/st/x", nil, e.token); r.code != 404 {
		t.Errorf("delete missing: %d", r.code)
	}
}

func TestFilePathEscape(t *testing.T) {
	e := newTestEnv(t)
	e.call("POST", "/v3/systems", storageSystem("st", "store"), 201)
	root, _ := e.srv.SystemRoot("st")
	dataDir := e.srv.DataDir()

	// A secret outside the system root, next to it on the same host and
	// outside the data dir entirely.
	outside := t.TempDir()
	os.WriteFile(filepath.Join(outside, "secret"), []byte("TOPSECRET"), 0o644)
	os.WriteFile(filepath.Join(dataDir, "hosts", "store", "sibling"), []byte("SIBLING"), 0o644)
	e.upload("st", "inside.txt", []byte("inside"))

	// ".." segments are clamped at rootDir, exactly like PathUtils.getRelativePath.
	// (Unencoded ".." segments never reach a handler: ServeMux redirects to
	// the cleaned path, as a fronting proxy would. Encoded slashes do.)
	for _, p := range []string{"..%2F..%2F..%2F..%2Fsibling", "..%2F..%2Fsibling", "a%2F..%2F..%2Fsibling", "%2F..%2Fsibling"} {
		r := e.do("GET", "/v3/files/content/st/"+p, nil, e.token)
		if strings.Contains(string(r.body), "SIBLING") {
			t.Errorf("%s escaped rootDir", p)
		}
	}
	list := listing(t, e.call("GET", "/v3/files/ops/st/..%2F..", nil, 200))
	if names(list) != "inside.txt" {
		t.Errorf("../.. listed %s, want the rootDir", names(list))
	}
	if r := e.upload("st", "..%2F..%2Fescaped.txt", []byte("x")); r.code != 200 {
		t.Errorf("clamped upload: %d %s", r.code, r.body)
	}
	if _, err := os.Stat(filepath.Join(root, "escaped.txt")); err != nil {
		t.Errorf("clamped upload did not land in rootDir: %v", err)
	}

	// Symlinks that point outside the root are refused.
	os.Symlink(filepath.Join(outside, "secret"), filepath.Join(root, "link-file"))
	os.Symlink(outside, filepath.Join(root, "link-dir"))
	for _, p := range []string{"link-file", "link-dir/secret"} {
		r := e.do("GET", "/v3/files/content/st/"+p, nil, e.token)
		if r.code != 400 || strings.Contains(string(r.body), "TOPSECRET") {
			t.Errorf("download via %s: %d %s", p, r.code, r.body)
		}
	}
	if r := e.do("GET", "/v3/files/ops/st/link-dir", nil, e.token); r.code != 400 {
		t.Errorf("list via symlinked dir: %d %s", r.code, r.body)
	}
	if r := e.upload("st", "link-dir/planted.txt", []byte("x")); r.code != 400 {
		t.Errorf("upload via symlinked dir: %d %s", r.code, r.body)
	}
	if _, err := os.Stat(filepath.Join(outside, "planted.txt")); err == nil {
		t.Errorf("upload escaped through symlink")
	}
	if r := e.do("POST", "/v3/files/ops/st", map[string]string{"path": "link-dir/newdir"}, e.token); r.code != 400 {
		t.Errorf("mkdir via symlinked dir: %d %s", r.code, r.body)
	}
	// Listing the root shows the links themselves without following them.
	list = listing(t, e.call("GET", "/v3/files/ops/st/", nil, 200))
	for _, f := range list {
		if strings.HasPrefix(f.Name, "link-") && f.Type != "symbolic_link" {
			t.Errorf("%s type = %s", f.Name, f.Type)
		}
	}
	// Deleting a symlink removes the link, not the target.
	e.call("DELETE", "/v3/files/ops/st/link-dir", nil, 200)
	if _, err := os.Stat(filepath.Join(outside, "secret")); err != nil {
		t.Errorf("delete followed the symlink: %v", err)
	}
}

func TestFilesUnauthorizedUploadIsPlainText(t *testing.T) {
	e := newTestEnv(t)
	e.call("POST", "/v3/systems", storageSystem("st", "store"), 201)
	tok := e.token
	e.token = ""
	r := e.upload("st", "f.txt", []byte("x"))
	e.token = tok
	if r.code != 401 || strings.HasPrefix(string(r.body), "{") {
		t.Errorf("unauthenticated upload: %d %s", r.code, r.body)
	}
}

// CHMOD through the native Linux operation, with the request's two fields
// only, as at TACC (2026-12): "recursive" is rejected.
func TestFilesChmod(t *testing.T) {
	e := newTestEnv(t)
	e.call("POST", "/v3/systems", storageSystem("st", "store"), 201)
	e.call("POST", "/v3/files/ops/st", map[string]string{"path": "jobs/j1"}, 200)
	perms := func() string {
		for _, f := range listing(t, e.call("GET", "/v3/files/ops/st/jobs", nil, 200)) {
			if f.Name == "j1" {
				return f.NativePermissions
			}
		}
		return ""
	}
	e.call("POST", "/v3/files/utils/linux/st/jobs/j1", map[string]string{"operation": "CHMOD", "argument": "755"}, 200)
	if p := perms(); p != "rwxr-xr-x" {
		t.Errorf("after 755: %s", p)
	}
	e.call("POST", "/v3/files/utils/linux/st/jobs/j1", map[string]string{"operation": "CHMOD", "argument": "700"}, 200)
	if p := perms(); p != "rwx------" {
		t.Errorf("after 700: %s", p)
	}
	e.call("POST", "/v3/files/utils/linux/st/jobs/j1", map[string]any{"operation": "CHMOD", "argument": "755", "recursive": false}, 400)
	e.call("POST", "/v3/files/utils/linux/st/jobs/j1", map[string]string{"operation": "CHMOD", "argument": "rwx"}, 400)
	if p := perms(); p != "rwx------" {
		t.Errorf("a rejected request changed the mode: %s", p)
	}
}
