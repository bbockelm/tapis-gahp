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
	want := []string{"app.yaml", "web/app.js", "web/glidein.sh", "web/index.html", "web/probe.sh", "web/styles.css"}
	if !slices.Equal(names, want) {
		t.Fatalf("entries %v, want %v", names, want)
	}

	// The glidein is annex/glidein.sh, executable.
	glidein, err := os.ReadFile(filepath.Join(testenv.ModuleRoot(), "annex", "glidein.sh"))
	if err != nil {
		t.Fatal(err)
	}
	if content(t, files["web/glidein.sh"]) != string(glidein) || files["web/glidein.sh"].Mode().Perm() != 0o755 {
		t.Errorf("web/glidein.sh is not annex/glidein.sh, mode 0755 (%v)", files["web/glidein.sh"].Mode())
	}
	probe, err := os.ReadFile(filepath.Join(testenv.ModuleRoot(), "annex", "probe.sh"))
	if err != nil {
		t.Fatal(err)
	}
	if content(t, files["web/probe.sh"]) != string(probe) || files["web/probe.sh"].Mode().Perm() != 0o755 {
		t.Errorf("web/probe.sh is not annex/probe.sh, mode 0755 (%v)", files["web/probe.sh"].Mode())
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
	if !strings.Contains(js, "fetch('glidein.sh'") {
		t.Error("app.js does not fetch glidein.sh by relative URL")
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

// apCollectors is what an access point with HTCondor's feature:HPC_ANNEX
// advertises as its schedd's CollectorHost.
const apCollectors = "cm.example.edu ap.example.edu:9618?sock=ap_collector"

// submitFile has app.js build the glidein's submit file.
func submitFile(t *testing.T, form map[string]any) string {
	t.Helper()
	return submitFileFor(t, form, apCollectors)
}

// submitFileFor is submitFile for a schedd advertising collectorHost.
func submitFileFor(t *testing.T, form map[string]any, collectorHost string) string {
	t.Helper()
	node := nodeOrSkip(t)
	in, _ := json.Marshal(form)
	script := `const m = require(process.argv[1]); const f = JSON.parse(process.argv[2]);
process.stdout.write(m.buildSubmit(f, {Name: "ap.example.edu", CollectorHost: process.argv[3]}, "webapi-site-tacc", "tacc-xyz", "alice"));`
	out, err := exec.Command(node, "-e", script, filepath.Join(testenv.ModuleRoot(), "siteapp", "web", "app.js"), string(in), collectorHost).CombinedOutput()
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
// reaches tapis_gahp and the glidein as intended.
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
		str("BatchProject") != "TG-ABC123" || str("TapisAnnexName") != "tacc-alice" || str("TapisAnnexCluster") != "stampede3" {
		t.Errorf("job ad:\n%s", job)
	}
	if b, _ := job.EvaluateAttrBool("TapisAnnex"); !b {
		t.Errorf("no TapisAnnex marker:\n%s", job)
	}

	spec, err := jobspec.Parse(blahAd(t, job))
	if err != nil {
		t.Fatal(err)
	}
	// The annex collector, found in the schedd's collectors, is both
	// where the schedd is looked up and the CCB: the glidein's token is
	// accepted there.
	const annexCollector = "ap.example.edu:9618?sock=ap_collector"
	wantArgs := []string{"--schedd", "ap.example.edu", "--pool", annexCollector, "--owner", "alice",
		"--token", "idtoken", "--annex-name", "tacc-alice", "--request-id", "tacc-xyz", "--idle", "600", "--lifetime", "14400",
		"--ccb", annexCollector}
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
	if spec.Executable != "glidein.sh" || !slices.Contains(inputs, "idtoken") || !slices.Contains(outputs, "glidein-logs.tar.gz") ||
		spec.CoresPerNode != 48 || spec.MemoryMB != 1 || spec.MaxMinutes != 240 || spec.Project != "TG-ABC123" ||
		spec.BaseURL != "https://tacc.tapis.io" || spec.CreddService != "webapi-site-tacc" ||
		spec.SetupFrom != "stampede3-tapis" || spec.SetupRoot != "/scratch/01234/alice" {
		t.Errorf("spec %+v (inputs %v, outputs %v)", spec, inputs, outputs)
	}

	// The glidein takes those arguments.
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "idtoken"), []byte("h.p.s\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	args := append([]string{filepath.Join(testenv.ModuleRoot(), "annex", "glidein.sh")}, spec.Args...)
	args = append(args, "--dry-run", filepath.Join(dir, "out"), "--tarball-url", "https://example.org/condor.tar.gz")
	cmd := exec.Command("bash", args...)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("glidein.sh %q: %v\n%s", spec.Args, err, out)
	}

	// The tapis grid type, and the options that add arguments. A CCB
	// given in the form wins over the one found.
	const givenCCB = "annex.example.edu:9618"
	form["gridtype"], form["requireTarget"], form["ccb"] = true, true, givenCCB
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
	argAfter := func(flag string) string {
		if i := slices.Index(spec.Args, flag); i >= 0 && i+1 < len(spec.Args) {
			return spec.Args[i+1]
		}
		return ""
	}
	if !slices.Contains(spec.Args, "--require-target") || argAfter("--ccb") != givenCCB || argAfter("--pool") != givenCCB {
		t.Errorf("arguments %q", spec.Args)
	}

	// A schedd with no annex collector: the glidein gets its collectors,
	// comma-separated, and no --ccb (glidein.sh defaults it to --pool).
	form["ccb"] = ""
	text = submitFileFor(t, form, "cm1.example.edu, cm2.example.edu")
	if sf, err = htcondor.ParseSubmitFile(strings.NewReader(text)); err != nil {
		t.Fatalf("%v\n%s", err, text)
	}
	if job, err = sf.MakeJobAd(htcondor.JobID{Cluster: 1, Proc: 0}, nil); err != nil {
		t.Fatal(err)
	}
	if spec, err = jobspec.Parse(blahAd(t, job)); err != nil {
		t.Fatal(err)
	}
	if argAfter("--pool") != "cm1.example.edu,cm2.example.edu" || slices.Contains(spec.Args, "--ccb") {
		t.Errorf("arguments %q", spec.Args)
	}
	form["ccb"] = givenCCB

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

// appCall runs one of app.js's exported functions under node, with JSON
// arguments, and returns its JSON result.
func appCall(t *testing.T, fn string, args ...any) string {
	t.Helper()
	node := nodeOrSkip(t)
	if args == nil {
		args = []any{}
	}
	in, _ := json.Marshal(args)
	script := `const m = require(process.argv[1]); const r = m[process.argv[2]](...JSON.parse(process.argv[3]));
process.stdout.write(typeof r === "string" ? r : JSON.stringify(r));`
	out, err := exec.Command(node, "-e", script, filepath.Join(testenv.ModuleRoot(), "siteapp", "web", "app.js"), fn, string(in)).CombinedOutput()
	if err != nil {
		t.Fatalf("node %s: %v\n%s", fn, err, out)
	}
	return string(out)
}

// taccinfo as Stampede3's login nodes print it (2026-12-03), with a
// second allocation added.
const taccinfoSample = `--------------------- Project balances for user alice -------------------------
| Name           Avail SUs     Expires |                                      |
| OTH25007             987  2027-03-31 |                                      |
| TG-ABC123456       -12.5  2026-12-31 |                                      |
------------------------ Disk quotas for user alice ---------------------------
| Disk         Usage (GB)     Limit    %Used   File Usage       Limit   %Used |
| /scratch            1.0       0.0     0.00            7           0    0.00 |
| /home1              0.0      14.0     0.00           11      500000    0.00 |
-------------------------------------------------------------------------------
`

// probe.sh's output is what the app reads: $SCRATCH and the allocations
// with their balances, from taccinfo, or from Slurm's list without it.
func TestProbeOutputContract(t *testing.T) {
	dir := t.TempDir()
	taccinfo := filepath.Join(dir, "taccinfo")
	if err := os.WriteFile(taccinfo, []byte("#!/bin/sh\ncat <<'EOF'\n"+taccinfoSample+"EOF\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	sacctmgr := filepath.Join(dir, "bin", "sacctmgr")
	if err := os.MkdirAll(filepath.Dir(sacctmgr), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sacctmgr, []byte("#!/bin/sh\nprintf 'default\\noth25007\\noth25007\\n'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	probe := filepath.Join(testenv.ModuleRoot(), "annex", "probe.sh")
	run := func(env ...string) string {
		t.Helper()
		cmd := exec.Command("sh", probe)
		cmd.Env = append([]string{"PATH=" + filepath.Dir(sacctmgr) + ":/usr/bin:/bin", "USER=alice", "SCRATCH=/scratch/01234/alice"}, env...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("probe.sh: %v\n%s", err, out)
		}
		return string(out)
	}

	got := appCall(t, "parseProbe", run("TACCINFO="+taccinfo))
	want := `{"scratch":"/scratch/01234/alice","allocations":[{"name":"OTH25007","sus":"987","expires":"2027-03-31"},` +
		`{"name":"TG-ABC123456","sus":"-12.5","expires":"2026-12-31"}]}`
	if got != want {
		t.Errorf("with taccinfo:\n got %s\nwant %s", got, want)
	}

	got = appCall(t, "parseProbe", run("TACCINFO="+filepath.Join(dir, "missing")))
	want = `{"scratch":"/scratch/01234/alice","allocations":[{"name":"oth25007","sus":"","expires":""}]}`
	if got != want {
		t.Errorf("with Slurm's list:\n got %s\nwant %s", got, want)
	}

	// Values of the wrong shape never reach the form.
	got = appCall(t, "parseProbe", "scratch=relative/path\nallocation=bad name|1|x\nallocation=$(x)|1|x\nnoise\n")
	if got != `{"scratch":"","allocations":[]}` {
		t.Errorf("bad values: %s", got)
	}
}

// The lookup job is a FORK job that sets up the account like a glidein
// does, and names no root unless one is filled in.
func TestProbeSubmitContract(t *testing.T) {
	f := map[string]any{"cluster": "vista", "tenant": "https://tacc.tapis.io", "from": "vista-tapis", "scratch": "", "gridtype": false}
	text := appCall(t, "buildProbeSubmit", f, "webapi-site-tacc")
	sf, err := htcondor.ParseSubmitFile(strings.NewReader(text))
	if err != nil {
		t.Fatalf("%v\n%s", err, text)
	}
	job, err := sf.MakeJobAd(htcondor.JobID{Cluster: 1, Proc: 0}, nil)
	if err != nil {
		t.Fatalf("%v\n%s", err, text)
	}
	if b, _ := job.EvaluateAttrBool("TapisAnnexProbe"); !b {
		t.Errorf("no TapisAnnexProbe marker:\n%s", job)
	}
	if b, _ := job.EvaluateAttrBool("TapisAnnex"); b {
		t.Errorf("the lookup would be listed as a glidein:\n%s", job)
	}
	spec, err := jobspec.Parse(blahAd(t, job))
	if err != nil {
		t.Fatal(err)
	}
	if s, _ := job.EvaluateAttrString("TapisAnnexCluster"); s != "vista" {
		t.Errorf("TapisAnnexCluster %q", s)
	}
	if !spec.Fork || spec.SetupFrom != "vista-tapis" || spec.SetupRoot != "" || spec.CreddService != "webapi-site-tacc" ||
		spec.BaseURL != "https://tacc.tapis.io" || spec.Executable != "probe.sh" {
		t.Errorf("spec %+v", spec)
	}
}

// The shapes the form checks accept the values real access points have.
// (v0.3.0's pool shape began with "[]", which in JavaScript is an empty
// class, and refused every schedd.)
// The annex collector is the schedd's collector that HTCondor's
// feature:HPC_ANNEX names: ?sock=ap_collector.
func TestAnnexCollectorOf(t *testing.T) {
	for _, c := range []struct{ collectorHost, want string }{
		{"cm.chtc.wisc.edu ap2001.chtc.wisc.edu:9618?sock=ap_collector", "ap2001.chtc.wisc.edu:9618?sock=ap_collector"},
		{"ap.example.edu:9618?sock=ap_collector,cm.example.edu", "ap.example.edu:9618?sock=ap_collector"},
		{"cm.example.edu ap.example.edu:9618?alias=ap.example.edu&sock=ap_collector", "ap.example.edu:9618?alias=ap.example.edu&sock=ap_collector"},
		{"condor.hep.wisc.edu,condor02.hep.wisc.edu", ""},
		{"cm.example.edu:9618?sock=collector", ""},
		{"cm.example.edu:9618?sock=ap_collector2", ""},
		{"cm.example.edu:9618?nosock=ap_collector", ""},
		{"", ""},
	} {
		if got := appCall(t, "annexCollectorOf", map[string]string{"CollectorHost": c.collectorHost}); got != c.want {
			t.Errorf("annexCollectorOf(%q) = %q, want %q", c.collectorHost, got, c.want)
		}
	}
}

// The access point is the server's own when the collector lists it, and
// otherwise the user chooses from the list, sorted by name.
func TestPickSchedds(t *testing.T) {
	ads := []map[string]string{
		{"Name": "cmsgrid02.hep.wisc.edu", "CollectorHost": "condor.hep.wisc.edu"},
		{"Name": "ap2001.chtc.wisc.edu", "CollectorHost": "cm.chtc.wisc.edu ap2001.chtc.wisc.edu:9618?sock=ap_collector"},
		{"Name": "Batlab-ap2001.chtc.wisc.edu", "CollectorHost": "batlab-cm.chtc.wisc.edu"},
		{"Name": "noncollector.example.edu"},
	}
	names := func(got string) string {
		var r struct {
			Ads []struct{ Name string } `json:"ads"`
			Own *struct{ Name string }  `json:"own"`
		}
		if err := json.Unmarshal([]byte(got), &r); err != nil {
			t.Fatalf("%v: %s", err, got)
		}
		var out []string
		for _, a := range r.Ads {
			out = append(out, a.Name)
		}
		own := ""
		if r.Own != nil {
			own = r.Own.Name
		}
		return strings.Join(out, " ") + " | " + own
	}
	for _, c := range []struct{ home, want string }{
		{"AP2001.chtc.wisc.edu", "ap2001.chtc.wisc.edu | ap2001.chtc.wisc.edu"},
		{"", "ap2001.chtc.wisc.edu Batlab-ap2001.chtc.wisc.edu cmsgrid02.hep.wisc.edu | "},
		{"elsewhere.example.edu", "ap2001.chtc.wisc.edu Batlab-ap2001.chtc.wisc.edu cmsgrid02.hep.wisc.edu | "},
	} {
		if got := names(appCall(t, "pickSchedds", ads, c.home)); got != c.want {
			t.Errorf("home %q: %q, want %q", c.home, got, c.want)
		}
	}
}

func TestShapes(t *testing.T) {
	node := nodeOrSkip(t)
	cases := []struct {
		Shape string `json:"shape"`
		Value string `json:"value"`
		OK    bool   `json:"-"`
	}{
		{"pool", "cm.chtc.wisc.edu,ap2001.chtc.wisc.edu:9618?sock=ap_collector", true},
		{"pool", "cm.example.edu:9618", true},
		{"pool", "[2607:f388::1]:9618", true},
		{"pool", "", false},
		{"pool", "cm.example.edu; rm -rf", false},
		{"ccb", "ap2001.chtc.wisc.edu:9618?sock=ap_collector", true},
		{"ccb", "", true},
		{"ccb", "x'y", false},
		{"schedd", "ap2001.chtc.wisc.edu", true},
		{"scratch", "/scratch/02597/bbockelm", true},
		{"project", "OTH25007", true},
		{"project", "", true},
	}
	in, _ := json.Marshal(cases)
	script := `const m = require(process.argv[1]); const cs = JSON.parse(process.argv[2]);
process.stdout.write(JSON.stringify(cs.map(c => m.SHAPES[c.shape].test(c.value))));`
	out, err := exec.Command(node, "-e", script, filepath.Join(testenv.ModuleRoot(), "siteapp", "web", "app.js"), string(in)).CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v\n%s", err, out)
	}
	var got []bool
	if err := json.Unmarshal(out, &got); err != nil || len(got) != len(cases) {
		t.Fatalf("node said %s (%v)", out, err)
	}
	for i, c := range cases {
		if got[i] != c.OK {
			t.Errorf("SHAPES.%s.test(%q) = %v, want %v", c.Shape, c.Value, got[i], c.OK)
		}
	}
}

// A failed glidein's row says why, from its stderr.
func TestGlideinError(t *testing.T) {
	for _, c := range []struct{ stderr, want string }{
		{"2026-12-03T16:20:17Z c454-033 ERROR: https://example.org/condor.tar.gz does not match its published SHA-256\n",
			"https://example.org/condor.tar.gz does not match its published SHA-256"},
		{"noise\n2026-12-03T16:20:17Z c1 ERROR: first\nmore noise\n2026-12-03T16:20:18Z c1 ERROR: second\n\n", "second"},
		{"make-personal-from-tarball: something broke\n\n", "make-personal-from-tarball: something broke"},
		{"", ""},
		{strings.Repeat("x", 400), strings.Repeat("x", 300) + "…"},
	} {
		if got := appCall(t, "glideinError", c.stderr); got != c.want {
			t.Errorf("glideinError(%q) = %q, want %q", c.stderr, got, c.want)
		}
	}
}

// The test job runs only on the user's annex, and its script reports
// where it ran and the slot it had.
func TestTestJobContract(t *testing.T) {
	for _, cl := range []struct{ id, arch string }{{"stampede3", "X86_64"}, {"vista", "aarch64"}} {
		t.Run(cl.id, func(t *testing.T) { testJobFor(t, cl.id, cl.arch) })
	}
	testScriptReports(t)
}

// testJobFor checks the test job for one cluster: it asks for that
// cluster's Arch, and not the access point's own as submit would.
func testJobFor(t *testing.T, cluster, arch string) {
	text := appCall(t, "buildTestSubmit", "tacc-alice", cluster)
	sf, err := htcondor.ParseSubmitFile(strings.NewReader(text))
	if err != nil {
		t.Fatalf("%v\n%s", err, text)
	}
	job, err := sf.MakeJobAd(htcondor.JobID{Cluster: 1, Proc: 0}, nil)
	if err != nil {
		t.Fatalf("%v\n%s", err, text)
	}
	if b, _ := job.EvaluateAttrBool("TapisAnnexTest"); !b {
		t.Errorf("no TapisAnnexTest marker:\n%s", job)
	}
	if b, _ := job.EvaluateAttrBool("TapisAnnex"); b {
		t.Errorf("the test job would be listed as a glidein:\n%s", job)
	}
	if s, _ := job.EvaluateAttrString("TargetAnnexName"); s != "tacc-alice" {
		t.Errorf("TargetAnnexName %q", s)
	}
	if s, _ := job.EvaluateAttrString("TapisAnnexCluster"); s != cluster {
		t.Errorf("TapisAnnexCluster %q", s)
	}
	if u, _ := job.EvaluateAttrInt("JobUniverse"); u != 5 {
		t.Errorf("JobUniverse %d", u)
	}
	req, ok := job.Lookup("Requirements")
	if !ok {
		t.Fatalf("no Requirements:\n%s", job)
	}
	// Submit's default OpSys is that of the host the test runs on; the
	// slot takes it.
	opsys := `"unused"`
	if m := regexp.MustCompile(`TARGET\.OpSys == ("[^"]*")`).FindStringSubmatch(req.String()); m != nil {
		opsys = m[1]
	}
	for _, slotArch := range []string{"X86_64", "aarch64"} {
		for _, c := range []struct {
			annex string
			want  bool
		}{{`"tacc-alice"`, slotArch == arch}, {`"tacc-bob"`, false}, {"undefined", false}} {
			m, err := classad.Parse(`[AnnexName = ` + c.annex + `; Arch = "` + slotArch + `"; OpSys = ` + opsys + `;
				Disk = 100000000; Memory = 190000; Cpus = 48; HasFileTransfer = true; FileSystemDomain = "tacc";
				CondorVersion = "$CondorVersion: 25.12.0 2026-01-01 $"]`)
			if err != nil {
				t.Fatal(err)
			}
			if got, _ := job.EvaluateExprWithTarget(req, m).BoolValue(); got != c.want {
				t.Errorf("AnnexName %s, Arch %s: Requirements %v, want %v (%s)", c.annex, slotArch, got, c.want, req)
			}
		}
	}
}

// testScriptReports runs the test job's script against a machine ad.
func testScriptReports(t *testing.T) {
	// The script.
	script := appCall(t, "testScript")
	dir := t.TempDir()
	path := filepath.Join(dir, "annex-test.sh")
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	if sc, err := exec.LookPath("shellcheck"); err == nil {
		if out, err := exec.Command(sc, path).CombinedOutput(); err != nil {
			t.Errorf("shellcheck: %v\n%s", err, out)
		}
	}
	ad := filepath.Join(dir, ".machine.ad")
	if err := os.WriteFile(ad, []byte("AnnexName = \"tacc-alice\"\nArch = \"aarch64\"\nCpus = 1\nGPUs = 1\nMemory = 128\nName = \"slot1_1@c123\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("/bin/sh", path)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "_CONDOR_MACHINE_AD=" + ad}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	for _, want := range []string{"Ran on ", "cores.", `AnnexName = "tacc-alice"`, `Arch = "aarch64"`, "Cpus = 1", "GPUs = 1", "Memory = 128"} {
		if !strings.Contains(string(out), want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(string(out), "slot1_1") {
		t.Errorf("output has more of the machine ad than asked:\n%s", out)
	}
}

// Each cluster copies a public system the shapes accept, and its queues
// are within Tapis's limits for it (2026-12-03).
func TestClusters(t *testing.T) {
	var clusters []struct {
		ID, Name, From, Arch, Queue string
		Queues                      []struct {
			Name               string
			Cores, Hours, Jobs int
		}
	}
	if err := json.Unmarshal([]byte(appCall(t, "clusters")), &clusters); err != nil {
		t.Fatal(err)
	}
	limits := map[string]struct{ cores, minutes, jobs int }{
		"skx": {48, 1440, 20}, "skx-dev": {48, 120, 3}, "icx": {80, 1440, 20}, "spr": {112, 1440, 36}, "pvc": {96, 2880, 4},
		"gh": {72, 2880, 20}, "gh-dev": {16, 120, 60}, "gg": {144, 2880, 20},
	}
	ids := map[string]bool{}
	for _, c := range clusters {
		ids[c.ID] = true
		if c.From != c.ID+"-tapis" || c.Name == "" || (c.Arch != "X86_64" && c.Arch != "aarch64") {
			t.Errorf("cluster %+v", c)
		}
		def := false
		for _, q := range c.Queues {
			def = def || q.Name == c.Queue
			l, ok := limits[q.Name]
			if !ok || q.Cores < 1 || q.Cores > l.cores || q.Hours < 1 || q.Hours*60 > l.minutes || q.Jobs < 1 || q.Jobs > l.jobs {
				t.Errorf("%s queue %+v, Tapis's limits %+v", c.ID, q, l)
			}
		}
		if !def {
			t.Errorf("%s: default queue %q is not among its queues", c.ID, c.Queue)
		}
	}
	if !ids["stampede3"] || !ids["vista"] {
		t.Errorf("clusters %v", ids)
	}
}

// What a browser stored before there was a choice of cluster is
// Stampede3's, without the "from" every save wrote.
func TestClusterValues(t *testing.T) {
	old := map[string]any{"scratch": "/scratch/1/alice", "project": "TG-1", "queue": "skx", "from": "stampede3-tapis", "nodes": "2"}
	if got := appCall(t, "clusterValues", old, "stampede3"); got != `{"scratch":"/scratch/1/alice","project":"TG-1","queue":"skx","from":""}` {
		t.Errorf("stampede3: %s", got)
	}
	if got := appCall(t, "clusterValues", old, "vista"); got != `{}` {
		t.Errorf("vista: %s", got)
	}
	saved := map[string]any{"scratch": "/old", "clusters": map[string]any{"stampede3": map[string]any{"scratch": "/new"}}}
	if got := appCall(t, "clusterValues", saved, "stampede3"); got != `{"scratch":"/new"}` {
		t.Errorf("stored per cluster: %s", got)
	}
}
