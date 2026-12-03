package siteapp_test

import (
	"archive/zip"
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/classad"
	htcondor "github.com/htcondor/golang-htcondor"

	"github.com/bbockelm/tapis-gahp/internal/jobspec"
	"github.com/bbockelm/tapis-gahp/internal/testenv"
	"github.com/bbockelm/tapis-gahp/siteapp"
)

func build(t *testing.T, version, revision string) []byte {
	t.Helper()
	var b bytes.Buffer
	if err := siteapp.Write(&b, testenv.ModuleRoot(), version, revision); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func open(t *testing.T, data []byte) map[string]*zip.File {
	t.Helper()
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]*zip.File{}
	for _, f := range zr.File {
		m[f.Name] = f
	}
	return m
}

func content(t *testing.T, f *zip.File) string {
	t.Helper()
	r, err := f.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestBundleIsReproducible(t *testing.T) {
	a, b := build(t, "1.2.3", "abc1234"), build(t, "1.2.3", "abc1234")
	if !bytes.Equal(a, b) {
		t.Fatal("two builds differ")
	}
	if bytes.Equal(a, build(t, "1.2.4", "abc1234")) {
		t.Fatal("the version is not in the bundle")
	}
}

func TestBundleContents(t *testing.T) {
	files := open(t, build(t, "1.2.3", "abc1234"))
	var names []string
	for n := range files {
		names = append(names, n)
	}
	slices.Sort(names)
	want := []string{"app.yaml", "web/app.js", "web/index.html", "web/pilot.sh", "web/styles.css"}
	if !slices.Equal(names, want) {
		t.Fatalf("entries %v, want %v", names, want)
	}

	// The pilot is annex/pilot.sh, executable.
	pilot, err := os.ReadFile(filepath.Join(testenv.ModuleRoot(), "annex", "pilot.sh"))
	if err != nil {
		t.Fatal(err)
	}
	if content(t, files["web/pilot.sh"]) != string(pilot) || files["web/pilot.sh"].Mode().Perm() != 0o755 {
		t.Errorf("web/pilot.sh is not annex/pilot.sh, mode 0755 (%v)", files["web/pilot.sh"].Mode())
	}

	// index.html: no <base> (the server injects one), and every reference
	// is to a file of the bundle, by relative URL.
	html := regexp.MustCompile(`<!--[\s\S]*?-->`).ReplaceAllString(content(t, files["web/index.html"]), "")
	if strings.Contains(strings.ToLower(html), "<base") {
		t.Error("index.html has a <base> tag")
	}
	refs := regexp.MustCompile(`(?i)(?:src|href)\s*=\s*"([^"]*)"`).FindAllStringSubmatch(html, -1)
	if len(refs) < 2 {
		t.Errorf("index.html references %v", refs)
	}
	for _, m := range refs {
		ref := m[1]
		if strings.Contains(ref, ":") || strings.HasPrefix(ref, "/") {
			t.Errorf("index.html references %q, not a relative URL", ref)
			continue
		}
		if files["web/"+ref] == nil {
			t.Errorf("index.html references %q, which is not in the bundle", ref)
		}
	}

	// The CSP has no unsafe-eval and allows nothing external.
	js := content(t, files["web/app.js"])
	for _, bad := range []string{"eval(", "new Function", "setTimeout('", `setTimeout("`, "setInterval('", `setInterval("`, "import("} {
		if strings.Contains(js, bad) {
			t.Errorf("app.js uses %s", bad)
		}
	}
	for name, text := range map[string]string{"index.html": html, "styles.css": content(t, files["web/styles.css"])} {
		if regexp.MustCompile(`(?i)(url\(|src=|href=)\s*["']?(https?:)?//`).MatchString(text) {
			t.Errorf("%s loads something from another origin", name)
		}
	}
	if !strings.Contains(js, "fetch('pilot.sh'") {
		t.Error("app.js does not fetch pilot.sh by relative URL")
	}
}

// app.yaml is read by the API server with unknown fields refused (and
// groups refused outright), and must name the app.
func TestManifest(t *testing.T) {
	text := content(t, open(t, build(t, "1.2.3", "abc1234"))["app.yaml"])
	known := map[string]bool{"name": true, "description": true, "icon": true, "version": true, "revision": true}
	got := map[string]string{}
	sc := bufio.NewScanner(strings.NewReader(text))
	for sc.Scan() {
		line := sc.Text()
		if strings.TrimSpace(line) == "" || strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		k, v, ok := strings.Cut(line, ":")
		if !ok || strings.HasPrefix(line, " ") {
			t.Fatalf("app.yaml line %q is not a top-level key", line)
		}
		if !known[k] {
			t.Errorf("app.yaml has %q, which the API server refuses", k)
		}
		got[k] = strings.TrimSpace(v)
	}
	if got["name"] == "" || got["version"] != "1.2.3" || got["revision"] != "abc1234" {
		t.Errorf("app.yaml %v", got)
	}
}

// The sidecar is what the API server checks: the first field is the
// bundle's SHA-256.
func TestSidecar(t *testing.T) {
	data := build(t, "", "")
	s := siteapp.Sidecar(data, siteapp.Name)
	fields := strings.Fields(s)
	sum := sha256.Sum256(data)
	if len(fields) != 2 || fields[0] != hex.EncodeToString(sum[:]) || fields[1] != "tapis-annex.zip" || !strings.HasSuffix(s, "\n") {
		t.Fatalf("sidecar %q", s)
	}
}

func TestAppJSSyntax(t *testing.T) {
	node := nodeOrSkip(t)
	if out, err := exec.Command(node, "--check", filepath.Join(testenv.ModuleRoot(), "siteapp", "web", "app.js")).CombinedOutput(); err != nil {
		t.Fatalf("node --check: %v\n%s", err, out)
	}
}

func nodeOrSkip(t *testing.T) string {
	t.Helper()
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not found")
	}
	return node
}

// submitFile has app.js build the pilot's submit file.
func submitFile(t *testing.T, form map[string]any) string {
	t.Helper()
	node := nodeOrSkip(t)
	in, _ := json.Marshal(form)
	script := `const m = require(process.argv[1]); const f = JSON.parse(process.argv[2]);
process.stdout.write(m.buildSubmit(f, {Name: "ap.example.edu", CollectorHost: "cm.example.edu ap.example.edu:9618?sock=ap_collector"}, "webapi-site-tacc", "tacc-xyz", "alice"));`
	out, err := exec.Command(node, "-e", script, filepath.Join(testenv.ModuleRoot(), "siteapp", "web", "app.js"), string(in)).CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v\n%s", err, out)
	}
	return string(out)
}

// blahAd is the job ad as the gridmanager hands it to tapis_gahp: the
// remote_ attributes without the prefix.
func blahAd(t *testing.T, job *classad.ClassAd) *classad.ClassAd {
	t.Helper()
	ad, err := classad.Parse(job.String())
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range job.GetAttributes() {
		if strings.HasPrefix(strings.ToLower(name), "remote_") {
			e, _ := job.Lookup(name)
			ad.InsertExpr(name[len("remote_"):], e)
		}
	}
	ad.InsertAttrString("Iwd", "/home/alice/annex")
	ad.InsertAttrString("gridtype", "tapis")
	return ad
}

// The submit file the app writes is one the access point accepts, and
// reaches tapis_gahp and the pilot as intended.
func TestSubmitFileContract(t *testing.T) {
	form := map[string]any{"scratch": "/scratch/01234/alice", "project": "TG-ABC123", "queue": "skx", "nodes": 2, "hours": 4,
		"idle": 10, "tenant": "https://tacc.tapis.io", "from": "stampede3-tapis", "cores": 48, "annex": "tacc-alice",
		"ccb": "", "tarball": "", "requireTarget": false, "gridtype": false}
	text := submitFile(t, form)
	sf, err := htcondor.ParseSubmitFile(strings.NewReader(text))
	if err != nil {
		t.Fatalf("%v\n%s", err, text)
	}
	job, err := sf.MakeJobAd(htcondor.JobID{Cluster: 1, Proc: 1}, nil)
	if err != nil {
		t.Fatalf("%v\n%s", err, text)
	}
	str := func(name string) string {
		s, _ := job.EvaluateAttrString(name)
		return s
	}
	if u, _ := job.EvaluateAttrInt("JobUniverse"); u != 9 || str("GridResource") != "batch tapis" || str("BatchQueue") != "skx" ||
		str("BatchProject") != "TG-ABC123" || str("TapisAnnexName") != "tacc-alice" {
		t.Errorf("job ad:\n%s", job)
	}
	if b, _ := job.EvaluateAttrBool("TapisAnnex"); !b {
		t.Errorf("no TapisAnnex marker:\n%s", job)
	}

	spec, err := jobspec.Parse(blahAd(t, job))
	if err != nil {
		t.Fatal(err)
	}
	wantArgs := []string{"--schedd", "ap.example.edu", "--pool", "cm.example.edu,ap.example.edu:9618?sock=ap_collector", "--owner", "alice",
		"--token", "idtoken", "--annex-name", "tacc-alice", "--request-id", "tacc-xyz", "--idle", "600", "--lifetime", "14400"}
	if !slices.Equal(spec.Args, wantArgs) {
		t.Errorf("arguments %q, want %q", spec.Args, wantArgs)
	}
	var inputs, outputs []string
	for _, in := range spec.Inputs {
		inputs = append(inputs, in.Remote)
	}
	for _, o := range spec.Outputs {
		outputs = append(outputs, o.Remote)
	}
	if spec.Executable != "pilot.sh" || !slices.Contains(inputs, "idtoken") || !slices.Contains(outputs, "pilot-logs.tar.gz") ||
		spec.CoresPerNode != 48 || spec.MaxMinutes != 240 || spec.Project != "TG-ABC123" ||
		spec.BaseURL != "https://tacc.tapis.io" || spec.CreddService != "webapi-site-tacc" ||
		spec.SetupFrom != "stampede3-tapis" || spec.SetupRoot != "/scratch/01234/alice" {
		t.Errorf("spec %+v (inputs %v, outputs %v)", spec, inputs, outputs)
	}

	// The pilot takes those arguments.
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "idtoken"), []byte("h.p.s\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	args := append([]string{filepath.Join(testenv.ModuleRoot(), "annex", "pilot.sh")}, spec.Args...)
	args = append(args, "--dry-run", filepath.Join(dir, "out"), "--tarball-url", "https://example.org/condor.tar.gz")
	cmd := exec.Command("bash", args...)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("pilot.sh %q: %v\n%s", spec.Args, err, out)
	}

	// The tapis grid type, and the options that add arguments.
	const annexCollector = "ap.example.edu:9618?sock=ap_collector"
	form["gridtype"], form["requireTarget"], form["ccb"] = true, true, annexCollector
	text = submitFile(t, form)
	sf, err = htcondor.ParseSubmitFile(strings.NewReader(text))
	if err != nil {
		t.Fatalf("%v\n%s", err, text)
	}
	if job, err = sf.MakeJobAd(htcondor.JobID{Cluster: 1, Proc: 0}, nil); err != nil {
		t.Fatal(err)
	}
	if spec, err = jobspec.Parse(blahAd(t, job)); err != nil {
		t.Fatal(err)
	}
	if g := str("GridResource"); g != "tapis https://tacc.tapis.io" {
		t.Errorf("GridResource %q", g)
	}
	// The annex collector is both the CCB and where the schedd is looked
	// up: the pilot's token is accepted there.
	argAfter := func(flag string) string {
		if i := slices.Index(spec.Args, flag); i >= 0 && i+1 < len(spec.Args) {
			return spec.Args[i+1]
		}
		return ""
	}
	if !slices.Contains(spec.Args, "--require-target") || argAfter("--ccb") != annexCollector || argAfter("--pool") != annexCollector {
		t.Errorf("arguments %q", spec.Args)
	}

	// After the first launch, $SCRATCH may be left out: the job names no
	// root, and tapis_gahp reads it from the user's system.
	form["scratch"] = ""
	text = submitFile(t, form)
	if sf, err = htcondor.ParseSubmitFile(strings.NewReader(text)); err != nil {
		t.Fatalf("%v\n%s", err, text)
	}
	if job, err = sf.MakeJobAd(htcondor.JobID{Cluster: 1, Proc: 0}, nil); err != nil {
		t.Fatal(err)
	}
	if _, ok := job.Lookup("remote_TapisSetupRoot"); ok {
		t.Errorf("a blank $SCRATCH was sent:\n%s", text)
	}
	if spec, err = jobspec.Parse(blahAd(t, job)); err != nil {
		t.Fatal(err)
	}
	if spec.SetupRoot != "" || spec.SetupFrom != "stampede3-tapis" {
		t.Errorf("setup from %q root %q", spec.SetupFrom, spec.SetupRoot)
	}
}
