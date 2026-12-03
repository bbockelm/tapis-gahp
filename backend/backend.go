// Package backend implements blah.Backend on top of Tapis: BLAH_JOB_SUBMIT
// stages the job's inputs to the execution system and submits a Tapis job,
// BLAH_JOB_STATUS maps the Tapis job state onto HTCondor's and, once the job
// finishes, brings its outputs back to the access point before reporting it
// complete.
package backend

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/bbockelm/golang-gahp/blah"
	"github.com/bbockelm/golang-gahp/ratelimit"
	"github.com/bbockelm/tapis-gahp/internal/jobspec"
	"github.com/bbockelm/tapis-gahp/internal/setup"
	"github.com/bbockelm/tapis-gahp/tapis"
	"github.com/bbockelm/tapis-gahp/tapiscred"
)

// LRMS is the batch type this backend answers to: grid_resource = batch tapis.
const LRMS = "tapis"

// Config configures the backend.
type Config struct {
	// AllowedBaseURLs, if set, are the only tenants a job may name
	// (TapisBaseUrl) besides the GAHP's own. Without it a job may name
	// any https tenant.
	AllowedBaseURLs []string
	// ExecSystemID is the default Tapis execution system.
	ExecSystemID string
	// AppID and AppVersion name the Tapis app that runs a job's wrapper
	// script. The app must run its first argument with /bin/sh in the job
	// directory; deploy/ has a definition.
	AppID, AppVersion string
	// StagingDir is where job directories are created on the execution
	// system, as a Tapis Files path (relative to the system's rootDir).
	StagingDir string
	// StateDir holds a record of each job whose outputs have been
	// delivered, so a repeated status query does not re-fetch them.
	StateDir string
	// Cleanup deletes the remote job directory after outputs arrive.
	Cleanup bool
	// MaxTransfers bounds concurrent file transfers, and concurrent
	// stagings. Default 8.
	MaxTransfers int
	// Tags are added to every Tapis job.
	Tags []string
	// AppArgs overrides the app arguments; default runs the wrapper.
	AppArgs []string
	// SubmitTimeout bounds BLAH_JOB_SUBMIT, stage-in included. It must be
	// below the gridmanager's GRIDMANAGER_GAHP_CALL_TIMEOUT (300s by
	// default): past that the gridmanager forgets the request, and a job
	// submitted afterwards would run untracked. Default 4 minutes.
	SubmitTimeout time.Duration
	// StagingTimeout bounds a job's staging (uploads and the Tapis submit),
	// including the part that continues after Submit returned a provisional
	// id. It starts once the staging has one of MaxTransfers staging slots.
	// Default 6 hours.
	StagingTimeout time.Duration
	// FileMode is the permission given to new output files on the access
	// point. Default 0644; tapis_gahp passes 0666 masked by its umask.
	FileMode os.FileMode
	// NoDefaultCredential means the GAHP has no credential of its own, so
	// every job must name one (TapisTokenFile or TapisCreddService/Handle).
	NoDefaultCredential bool
	// CreddSource returns the token source for a credential kept in the
	// credd, for jobs that name one; nil when the GAHP cannot reach a credd.
	CreddSource func(service, handle, baseURL string) tapis.TokenSource
	// DefaultCredentialFile is the job owner's own credential file
	// (~/.tapis/credential.json), used by jobs that name no credential when
	// the GAHP has none configured. It may not exist yet.
	DefaultCredentialFile string
	// SetupRecord is the job owner's ~/.tapis/setup.json: the system and app
	// htcondor-tapis setup made, the defaults for jobs that name none.
	SetupRecord string
	// SetupFrom and SetupRoot are the defaults of a job's TapisSetupFrom
	// and TapisSetupRoot: with both, a job whose owner has no execution
	// system or runner app gets them made (as htcondor-tapis setup does)
	// before it is submitted. SetupRoot may hold {tapis_user}.
	SetupFrom, SetupRoot string
	// RateLimit bounds the requests sent to each tenant; nil is unlimited.
	// Each tenant has its own limiter, so one tenant's overload (429 with
	// Retry-After) does not hold back the others.
	RateLimit *ratelimit.Options

	Logger *slog.Logger
}

// Backend is a Tapis-backed blah.Backend. Each Backend value talks to Tapis
// with one credential; forJob returns a view with a job's own credential.
type Backend struct {
	*core
	c *tapis.Client
}

// core is the state shared by every credential view.
type core struct {
	cfg Config
	log *slog.Logger
	sem chan struct{}
	def *tapis.Client // the GAHP-wide credential; may have no tokens

	credMu  sync.Mutex
	clients map[string]*tapis.Client // by job context (tenant and credential)
	limited map[string]*http.Client  // by tenant, when rate limited

	stageSem chan struct{} // bounds concurrent stagings
	// recMu orders resuming a staging after its record against cancelling it.
	recMu sync.Mutex

	mu       sync.Mutex
	stageOut map[string]*stageResult // in-flight and finished stage-outs, by uuid
	stagings map[string]*stagingRun  // stagings under way, by submit-key hash
	versions map[string]appVersion   // resolved "latest" app versions

	setups autoSetups // per-user setups made or checked at submit

	// ctx scopes work that outlives a request: stage-outs and cleanup.
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

type appVersion struct {
	version string
	at      time.Time
}

type stageResult struct {
	done chan struct{}
	ad   *classad.ClassAd
	err  error
}

// New returns a backend.
func New(c *tapis.Client, cfg Config) *Backend {
	if cfg.StagingDir == "" {
		cfg.StagingDir = "htcondor-jobs"
	}
	if cfg.MaxTransfers <= 0 {
		cfg.MaxTransfers = 8
	}
	if cfg.SubmitTimeout <= 0 {
		cfg.SubmitTimeout = 4 * time.Minute
	}
	if cfg.StagingTimeout <= 0 {
		cfg.StagingTimeout = 6 * time.Hour
	}
	if cfg.FileMode == 0 {
		cfg.FileMode = 0o644
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &Backend{c: c, core: &core{
		cfg:      cfg,
		log:      log,
		sem:      make(chan struct{}, cfg.MaxTransfers),
		stageSem: make(chan struct{}, cfg.MaxTransfers),
		def:      c,
		clients:  map[string]*tapis.Client{},
		limited:  map[string]*http.Client{},
		stageOut: map[string]*stageResult{},
		stagings: map[string]*stagingRun{},
		versions: map[string]appVersion{},
		setups:   autoSetups{gates: map[string]chan struct{}{}, done: map[string]time.Time{}},
		ctx:      ctx,
		cancel:   cancel,
	}}
	if cfg.RateLimit != nil && c != nil {
		c.HTTP = b.httpFor(c.BaseURL, c.HTTP)
	}
	return b
}

// httpFor returns the HTTP client for a tenant: base, wrapped in the
// tenant's rate limiter when one is configured. Callers hold credMu or run
// before the backend is shared.
func (b *Backend) httpFor(baseURL string, base *http.Client) *http.Client {
	if b.cfg.RateLimit == nil {
		return base
	}
	key := strings.TrimRight(baseURL, "/")
	if hc, ok := b.limited[key]; ok {
		return hc
	}
	o := *b.cfg.RateLimit
	if o.Logger == nil {
		o.Logger = b.log.With("tenant", key)
	}
	hc := *base
	hc.Transport = ratelimit.NewTransport(base.Transport, o)
	b.limited[key] = &hc
	return &hc
}

// forJob returns the view for a submitted job. Jobs submitted before job
// ids carried their context have it in a local record.
func (b *Backend) forJob(uuid string, jc jobContext) (*Backend, error) {
	if jc.isDefault() {
		if p := b.statePath(uuid); p != "" {
			if raw, err := os.ReadFile(strings.TrimSuffix(p, ".ad") + ".cred"); err == nil {
				jc.TokenFile = strings.TrimSpace(string(raw))
			}
		}
	}
	return b.withContext(jc)
}

// Close stops background stage-outs and cleanups and waits for them, so
// that interrupted downloads remove their temporary files.
func (b *Backend) Close() {
	b.cancel()
	b.wg.Wait()
}

// background runs f detached from any request, until Close.
func (b *Backend) background(f func(ctx context.Context)) {
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		f(b.ctx)
	}()
}

// resolveAppVersion returns version, or the app's latest version when
// version is empty. Tapis requires appVersion on every job.
func (b *Backend) resolveAppVersion(ctx context.Context, id, version string) (string, error) {
	if version != "" {
		return version, nil
	}
	b.mu.Lock()
	v, ok := b.versions[id]
	b.mu.Unlock()
	if ok && time.Since(v.at) < 10*time.Minute {
		return v.version, nil
	}
	app, err := b.c.GetApp(ctx, id, "")
	if err != nil {
		return "", fmt.Errorf("looking up the latest version of Tapis app %s: %w", id, err)
	}
	b.mu.Lock()
	b.versions[id] = appVersion{version: app.Version, at: time.Now()}
	b.mu.Unlock()
	return app.Version, nil
}

// notes is the GAHP's record inside the Tapis job, enough to finish the job
// after a GAHP restart: BLAH_JOB_STATUS carries only the job id.
type notes struct {
	Version int              `json:"version"`
	System  string           `json:"system"`
	Dir     string           `json:"dir"`
	Iwd     string           `json:"iwd"`
	Outputs []jobspec.Output `json:"outputs"`
	// All is set when every new top-level file comes back; Inputs lists
	// the staged top-level names, which are not new.
	All    bool     `json:"all,omitempty"`
	Inputs []string `json:"inputs,omitempty"`
	// Key is the gridmanager's JobDirectory, compared in full before a
	// repeated submit adopts this job (the tag holds only its hash).
	Key string `json:"key,omitempty"`
}

// keyTagPrefix starts the tag carrying a job's submit-key hash.
const keyTagPrefix = "htcondor-key-"

// terminal are the Tapis states a repeated submit never adopts.
const terminal = "FINISHED,CANCELLED,FAILED"

// findSubmitted returns the live Tapis job an earlier submit of this job
// created, if any: the gridmanager repeats a submit whose reply it lost.
func (b *Backend) findSubmitted(ctx context.Context, key, hash string, jc jobContext) (string, bool, error) {
	found, err := b.c.SearchJobs(ctx, url.Values{"tags.contains": {keyTagPrefix + hash}, "status.nin": {terminal}})
	if err != nil {
		return "", false, err
	}
	for _, s := range found {
		if !uuidRE.MatchString(s.UUID) {
			continue
		}
		job, err := b.c.GetJob(ctx, s.UUID)
		if err != nil {
			return "", false, err
		}
		if n, err := parseNotes(job); err == nil && n.Key == key {
			return jobIDWith(job.UUID, jc), true, nil
		}
	}
	return "", false, nil
}

const notesKey = "htcondor"

var uuidRE = regexp.MustCompile(`^[0-9A-Za-z][0-9A-Za-z._-]*$`)

func jobTags(keyHash string, extra []string) []string {
	tags := []string{"htcondor"}
	if keyHash != "" {
		tags = append(tags, keyTagPrefix+keyHash)
	}
	return append(tags, extra...)
}

func randomSuffix() string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

var unsafeName = regexp.MustCompile(`[^A-Za-z0-9._-]`)

// Submit implements blah.Backend.
func (b *Backend) Submit(ctx context.Context, ad *classad.ClassAd) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, b.cfg.SubmitTimeout)
	defer cancel()
	spec, err := jobspec.Parse(ad)
	if err != nil {
		return "", err
	}
	jc := jobContext{BaseURL: spec.BaseURL, TokenFile: spec.TokenFile, CreddService: spec.CreddService, CreddHandle: spec.CreddHandle}
	if jc.TokenFile == "" && jc.CreddService == "" && jc.CreddHandle == "" && b.cfg.NoDefaultCredential {
		// The job owner's own login, if there is one.
		if p := b.cfg.DefaultCredentialFile; p != "" {
			if _, err := os.Stat(p); err == nil {
				jc.TokenFile = p
			}
		}
		if jc.TokenFile == "" {
			return "", fmt.Errorf("no Tapis credential: run `htcondor-tapis login` (it writes %s), or name one with +remote_TapisTokenFile or +remote_TapisCreddService", b.cfg.DefaultCredentialFile)
		}
	}
	if jc.BaseURL == b.def.BaseURL {
		jc.BaseURL = "" // the GAHP's own tenant: keep the id short
	}
	if b, err = b.withContext(jc); err != nil {
		return "", err
	}
	// Fail on a missing or expired credential before touching Tapis, so
	// the hold reason is the credential problem alone.
	tapisUser := ""
	if b.c.Tokens != nil {
		tok, err := b.c.Tokens.Token(ctx)
		if err != nil {
			return "", err
		}
		tapisUser = tapiscred.JWTUsername(tok)
	}
	key, keyHash, haveKey := blah.SubmitKey(ad)
	if haveKey {
		// A repeated submit of a job whose inputs are still uploading.
		if r := b.existingStaging(key, keyHash); r != nil {
			return b.await(ctx, r)
		}
		id, ok, err := b.findSubmitted(ctx, key, keyHash, jc)
		if err != nil {
			return "", fmt.Errorf("checking for an earlier submit of this job: %w", err)
		}
		if ok {
			b.log.Info("submit repeated; returning the existing Tapis job", "id", id)
			return id, nil
		}
	}
	// The system and app: the job's, else the one the job asks to have set
	// up, else the administrator's default (which may be a {tapis_user}
	// template), else what htcondor-tapis setup made for the job owner on
	// this tenant, else the one the administrator's setup default makes.
	rec, haveRec := setup.LoadRecord(b.cfg.SetupRecord)
	haveRec = haveRec && rec.For(b.c.BaseURL)
	setupFrom, setupRoot := spec.SetupFrom, spec.SetupRoot
	if setupFrom == "" {
		setupFrom = b.cfg.SetupFrom
	}
	if setupRoot == "" {
		setupRoot = setup.Expand(b.cfg.SetupRoot, tapisUser)
	}
	autoSystem := ""
	if setupFrom != "" && tapisUser != "" {
		o := setup.Options{User: tapisUser, From: setupFrom}
		o.Defaults()
		autoSystem = o.System
	}
	system := spec.ExecSystemID
	if system == "" && spec.SetupFrom != "" {
		system = autoSystem
	}
	if system == "" {
		system = b.cfg.ExecSystemID
	}
	if system == "" && haveRec {
		system = rec.System
	}
	if system == "" {
		system = autoSystem
	}
	system = setup.Expand(system, tapisUser)
	if system == "" {
		return "", errors.New("no Tapis execution system: run `htcondor-tapis setup`, name one with +remote_TapisExecSystemId, or have tapis_gahp make one with +remote_TapisSetupFrom and +remote_TapisSetupRoot")
	}
	appID, appVersion := b.cfg.AppID, b.cfg.AppVersion
	if spec.AppID != "" {
		appID, appVersion = spec.AppID, spec.AppVersion
	}
	if appID == "" && haveRec && rec.System == system {
		appID, appVersion = rec.App, rec.AppVersion
	}
	if appID == "" && tapisUser != "" {
		appID = "htcondor-runner-{tapis_user}"
	}
	appID = setup.Expand(appID, tapisUser)
	if appID == "" {
		return "", errors.New("no Tapis app: run `htcondor-tapis setup`, or name one with +remote_TapisAppId")
	}
	if setupFrom != "" && tapisUser != "" {
		if err := b.ensureSetup(ctx, setupFrom, setupRoot, tapisUser, system, appID); err != nil {
			return "", err
		}
	}
	if appVersion, err = b.resolveAppVersion(ctx, appID, appVersion); err != nil {
		return "", err
	}

	// The gridmanager's JobDirectory is unique per job; the suffix keeps a
	// resubmission (after a hold and release) out of the old directory.
	base, _ := ad.EvaluateAttrString("JobDirectory")
	if base == "" {
		base = "job"
	}
	dirName := unsafeName.ReplaceAllString(base, "_") + "-" + randomSuffix()
	stagingDir := b.cfg.StagingDir
	if spec.StagingDir != "" {
		stagingDir = spec.StagingDir
	}
	spec.FindPrivateInputs()
	if _, err := spec.Wrapper(); err != nil {
		return "", err
	}
	p := &plan{spec: spec, ad: ad.String(), jc: jc, key: key, system: system,
		appID: appID, appVersion: appVersion, dir: path.Join(stagingDir, dirName)}
	if haveKey {
		p.hash = keyHash
	}
	return b.await(ctx, b.startStaging(p, false))
}

// plan is a job's staging and Tapis submit, resolved by Submit or read
// back from a staging record.
type plan struct {
	spec       *jobspec.Spec
	ad         string // the submit ad, for the staging record
	jc         jobContext
	key, hash  string // submit key and its hash; hash is "" without a key
	system     string
	appID      string
	appVersion string
	dir        string
	// resumed: an earlier GAHP started this staging, and may have
	// submitted the Tapis job before it stopped.
	resumed bool
}

// stageAndSubmit uploads a job's files and submits its Tapis job, within
// a staging slot and TAPIS_GAHP_STAGING_TIMEOUT. It returns the job's uuid.
func (b *Backend) stageAndSubmit(ctx context.Context, p *plan) (string, error) {
	if err := acquire(ctx, b.stageSem); err != nil {
		return "", err
	}
	defer func() { <-b.stageSem }()
	tctx, cancel := context.WithTimeout(ctx, b.cfg.StagingTimeout)
	defer cancel()
	timedOut := func(err error) error {
		if ctx.Err() == nil && tctx.Err() != nil {
			return fmt.Errorf("staging inputs took longer than %v (TAPIS_GAHP_STAGING_TIMEOUT); send large inputs as URLs: %w", b.cfg.StagingTimeout, err)
		}
		return err
	}
	if p.resumed {
		// The earlier GAHP may have submitted the job and stopped before
		// recording it. Until that is known, the directory stays.
		uuid, err := b.findAttempt(tctx, p)
		if err != nil {
			return "", timedOut(fmt.Errorf("checking for a Tapis job an earlier tapis_gahp submitted: %w", err))
		}
		if uuid != "" {
			b.log.Info("resumed staging: an earlier tapis_gahp had submitted the job", "uuid", uuid)
			return uuid, nil
		}
	}
	uuid, err := b.stageAndSubmitOnce(tctx, p)
	if err != nil && b.ctx.Err() == nil {
		// Not at shutdown, when a restarted GAHP resumes into the same
		// directory.
		b.removeDir(p.system, p.dir)
	}
	if err != nil {
		return "", timedOut(err)
	}
	return uuid, nil
}

func (b *Backend) stageAndSubmitOnce(ctx context.Context, p *plan) (string, error) {
	spec, system, dir, key := p.spec, p.system, p.dir, p.key
	wrapper, err := spec.Wrapper()
	if err != nil {
		return "", err
	}
	if err := b.c.Mkdir(ctx, system, dir); err != nil {
		return "", fmt.Errorf("creating job directory %s on %s: %w", dir, system, err)
	}
	// Owner-only before anything is uploaded: uploads take the account's
	// umask, and inputs (a glidein's token, say) wait there until the job
	// starts. Best effort: the system may not allow it.
	if err := b.c.Chmod(ctx, system, dir, "700"); err != nil {
		b.log.Warn("could not make the job directory owner-only", "system", system, "dir", dir, "err", err)
	}
	var fileInputs []tapis.FileInput
	if err := b.stageIn(ctx, system, dir, spec, wrapper, &fileInputs); err != nil {
		return "", err
	}

	// The submit ad has no job id; the directory name carries the pool,
	// schedd and cluster.proc. Keep its distinctive tail.
	name := path.Base(dir)
	if len(name) > 64 {
		name = name[len(name)-64:]
	}

	n := notes{Version: 1, System: system, Dir: dir, Iwd: spec.Iwd, Outputs: spec.Outputs, All: spec.AllOutputs, Key: key}
	if spec.AllOutputs {
		for _, in := range spec.Inputs {
			if in.Contents {
				ents, _ := os.ReadDir(in.Local) // staged above, so readable
				for _, e := range ents {
					n.Inputs = append(n.Inputs, e.Name())
				}
			} else {
				n.Inputs = append(n.Inputs, strings.SplitN(in.Remote, "/", 2)[0])
			}
		}
	}
	appArgs := b.cfg.AppArgs
	if len(appArgs) == 0 {
		appArgs = []string{jobspec.WrapperName}
	}
	ps := &tapis.ParameterSet{}
	for _, a := range appArgs {
		ps.AppArgs = append(ps.AppArgs, tapis.Arg{Arg: a})
	}
	// Scheduler options are for the batch scheduler, which a FORK job
	// does not go through.
	if spec.Project != "" && !spec.Fork {
		ps.SchedulerOptions = append(ps.SchedulerOptions, tapis.Arg{Name: "htcondor-project", Arg: "--account=" + spec.Project})
	}
	if spec.GPUs > 0 && !spec.Fork {
		ps.SchedulerOptions = append(ps.SchedulerOptions, tapis.Arg{Name: "htcondor-gpus", Arg: fmt.Sprintf("--gpus=%d", spec.GPUs)})
	}
	if spec.ExtraArgs != "" && !spec.Fork {
		ps.SchedulerOptions = append(ps.SchedulerOptions, tapis.Arg{Name: "htcondor-extra", Arg: spec.ExtraArgs})
	}
	jobDir := "/" + strings.TrimLeft(dir, "/") // Jobs paths are relative to rootDir
	req := &tapis.SubmitRequest{
		Name:                   name,
		AppID:                  p.appID,
		AppVersion:             p.appVersion,
		Description:            "HTCondor job submitted by tapis_gahp",
		ExecSystemID:           system,
		JobType:                jobType(spec),
		ExecSystemExecDir:      jobDir,
		ExecSystemInputDir:     jobDir,
		ExecSystemOutputDir:    jobDir,
		ExecSystemLogicalQueue: spec.Queue,
		// The GAHP fetches outputs from the job directory itself.
		ArchiveMode:  "NEVER",
		NodeCount:    spec.Nodes,
		CoresPerNode: spec.CoresPerNode,
		MemoryMB:     spec.MemoryMB,
		MaxMinutes:   spec.MaxMinutes,
		FileInputs:   fileInputs,
		ParameterSet: ps,
		Tags:         jobTags(p.hash, b.cfg.Tags),
		Notes:        map[string]any{notesKey: n},
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	job, err := b.c.SubmitJob(ctx, req)
	if err != nil {
		return "", fmt.Errorf("submitting Tapis job: %w", err)
	}
	if !uuidRE.MatchString(job.UUID) {
		b.removeDir(system, dir)
		return "", fmt.Errorf("Tapis returned a malformed job id %q", job.UUID)
	}
	b.log.Info("submitted", "uuid", job.UUID, "system", system, "dir", dir, "tenant", b.c.BaseURL)
	return job.UUID, nil
}

// jobType is the Tapis job type a job asks for: FORK, or the app's
// (BATCH for the runner app).
func jobType(spec *jobspec.Spec) string {
	if spec.Fork {
		return "FORK"
	}
	return ""
}

func (b *Backend) removeDir(system, dir string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := b.c.Delete(ctx, system, dir); err != nil && !tapis.IsNotFound(err) {
		b.log.Warn("removing remote job directory", "system", system, "dir", dir, "err", err)
	}
}

func (b *Backend) acquire(ctx context.Context) error { return acquire(ctx, b.sem) }

func acquire(ctx context.Context, sem chan struct{}) error {
	select {
	case sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *Backend) release() { <-b.sem }

func (b *Backend) uploadFile(ctx context.Context, system, remote, local string) error {
	if err := b.acquire(ctx); err != nil {
		return err
	}
	defer b.release()
	if _, err := os.Stat(local); err != nil {
		return fmt.Errorf("input %s: %w", local, err)
	}
	open := func() (io.ReadCloser, error) { return os.Open(local) }
	if err := b.c.Upload(ctx, system, remote, open); err != nil {
		return fmt.Errorf("uploading %s: %w", local, err)
	}
	return nil
}

// uploadTree uploads a local file or directory to remote.
func (b *Backend) uploadTree(ctx context.Context, system, remote, local string) error {
	st, err := os.Stat(local)
	if err != nil {
		return fmt.Errorf("input %s: %w", local, err)
	}
	if !st.IsDir() {
		return b.uploadFile(ctx, system, remote, local)
	}
	if remote != "" && remote != "." {
		if err := b.c.Mkdir(ctx, system, remote); err != nil {
			return fmt.Errorf("creating %s: %w", remote, err)
		}
	}
	ents, err := os.ReadDir(local)
	if err != nil {
		return err
	}
	for _, e := range ents {
		if err := b.uploadTree(ctx, system, path.Join(remote, e.Name()), filepath.Join(local, e.Name())); err != nil {
			return err
		}
	}
	return nil
}

func (b *Backend) stageIn(ctx context.Context, system, dir string, spec *jobspec.Spec, wrapper string, fileInputs *[]tapis.FileInput) error {
	if err := b.acquire(ctx); err != nil {
		return err
	}
	err := b.c.UploadBytes(ctx, system, path.Join(dir, jobspec.WrapperName), []byte(wrapper))
	b.release()
	if err != nil {
		return fmt.Errorf("uploading job wrapper: %w", err)
	}
	var wg sync.WaitGroup
	errs := make([]error, len(spec.Inputs))
	for i, in := range spec.Inputs {
		if in.URL != "" {
			*fileInputs = append(*fileInputs, tapis.FileInput{SourceURL: in.URL, TargetPath: in.Remote})
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = b.uploadTree(ctx, system, path.Join(dir, in.Remote), in.Local)
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}

// Status implements blah.Backend.
func (b *Backend) Status(ctx context.Context, id string) (*classad.ClassAd, error) {
	ref, err := parseAnyID(id)
	if err != nil {
		return nil, err
	}
	if ref.hash != "" {
		return b.stagingStatus(ctx, id, ref)
	}
	return b.statusUUID(ctx, id, ref.uuid, ref.jc)
}

// statusUUID is the status of Tapis job uuid; id is the job id the
// gridmanager knows it by.
func (b *Backend) statusUUID(ctx context.Context, id, uuid string, jc jobContext) (*classad.ClassAd, error) {
	if ad := b.loadState(uuid); ad != nil {
		return ad, nil
	}
	b, err := b.forJob(uuid, jc)
	if err != nil {
		return nil, err
	}
	job, err := b.c.GetJob(ctx, uuid)
	if err != nil {
		if tapis.IsNotFound(err) {
			return nil, blah.Errorf(1, "Job %s not found in Tapis", id)
		}
		return nil, err
	}
	switch job.Status {
	case tapis.StatusFailed:
		msg := job.LastMessage
		if msg == "" {
			msg = job.Condition
		}
		ad := heldAd("Tapis job failed: " + flatten(msg))
		ad.InsertAttrString("BatchJobId", uuid)
		ad.InsertAttrString("TapisStatus", job.Status)
		return ad, nil
	case tapis.StatusFinished:
		return b.finish(ctx, job)
	}
	ad := liveAd(uuid, job.Status)
	if job.RemoteJobID != "" {
		ad.InsertAttrString("RemoteBatchJobId", job.RemoteJobID)
	}
	return ad, nil
}

// liveAd is the status of a job in any state but FINISHED and FAILED,
// which need more than the state (outputs fetched, the failure message).
// Status and StatusMany share it.
func liveAd(uuid, status string) *classad.ClassAd {
	ad := classad.New()
	ad.InsertAttrString("BatchJobId", uuid)
	ad.InsertAttrString("TapisStatus", status)
	switch status {
	case "RUNNING", "ARCHIVING":
		ad.InsertAttr("JobStatus", blah.StatusRunning)
	case "PAUSED":
		// Not a hold: the gridmanager would cancel a held job, and a
		// paused Tapis job can resume.
		ad.InsertAttr("JobStatus", blah.StatusIdle)
	case tapis.StatusCancelled:
		ad.InsertAttr("JobStatus", blah.StatusRemoved)
	default: // PENDING, PROCESSING_INPUTS, STAGING_*, SUBMITTING_JOB, QUEUED, BLOCKED
		ad.InsertAttr("JobStatus", blah.StatusIdle)
	}
	return ad
}

func flatten(s string) string {
	s = strings.NewReplacer("\r", " ", "\n", " ").Replace(s)
	if len(s) > 512 {
		s = s[:512] + "..."
	}
	return s
}

// finish stages a finished job's outputs back once, however many status
// queries arrive while it runs. The transfer is detached from the request,
// so a slow one outlives the gridmanager's command timeout; a poll that
// arrives meanwhile reports the job running. A failed attempt is reported
// to the poll that finds it, so the gridmanager counts the failure (and
// holds the job after BATCH_GAHP_CHECK_STATUS_ATTEMPTS), and the next poll
// tries again.
func (b *Backend) finish(ctx context.Context, job *tapis.Job) (*classad.ClassAd, error) {
	b.mu.Lock()
	sr, ok := b.stageOut[job.UUID]
	if ok && isDone(sr.done) && sr.err != nil {
		delete(b.stageOut, job.UUID)
		b.mu.Unlock()
		return nil, fmt.Errorf("fetching outputs: %w", sr.err)
	}
	if !ok {
		sr = &stageResult{done: make(chan struct{})}
		b.stageOut[job.UUID] = sr
		b.background(func(bctx context.Context) {
			ad, err := b.stageOutJob(bctx, job)
			if err != nil {
				b.log.Warn("stage-out failed", "uuid", job.UUID, "err", err)
			}
			sr.ad, sr.err = ad, err
			close(sr.done)
		})
	}
	b.mu.Unlock()

	wait := time.NewTimer(30 * time.Second)
	defer wait.Stop()
	select {
	case <-sr.done:
		if sr.err != nil {
			b.mu.Lock()
			delete(b.stageOut, job.UUID)
			b.mu.Unlock()
			return nil, fmt.Errorf("fetching outputs: %w", sr.err)
		}
		return sr.ad, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-wait.C:
		ad := classad.New()
		ad.InsertAttrString("BatchJobId", job.UUID)
		ad.InsertAttrString("TapisStatus", job.Status)
		ad.InsertAttr("JobStatus", blah.StatusRunning)
		return ad, nil
	}
}

func isDone(c chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

func parseNotes(job *tapis.Job) (*notes, error) {
	var all map[string]json.RawMessage
	if len(job.Notes) == 0 {
		return nil, errors.New("Tapis job has no notes; was it submitted by tapis_gahp?")
	}
	// Tapis may return notes as an object or as a JSON string.
	raw := job.Notes
	var s string
	if json.Unmarshal(raw, &s) == nil {
		raw = json.RawMessage(s)
	}
	if err := json.Unmarshal(raw, &all); err != nil {
		return nil, fmt.Errorf("decoding job notes: %w", err)
	}
	var n notes
	if err := json.Unmarshal(all[notesKey], &n); err != nil || n.Dir == "" {
		return nil, fmt.Errorf("job notes lack the %q record", notesKey)
	}
	return &n, nil
}

func (b *Backend) stageOutJob(ctx context.Context, job *tapis.Job) (*classad.ClassAd, error) {
	n, err := parseNotes(job)
	if err != nil {
		return nil, err
	}
	ad := classad.New()
	ad.InsertAttrString("BatchJobId", job.UUID)
	ad.InsertAttrString("TapisStatus", job.Status)

	rc, err := b.readExitStatus(ctx, n)
	if err != nil {
		if tapis.IsNotFound(err) {
			ad.InsertAttr("JobStatus", blah.StatusHeld)
			ad.InsertAttrString("HoldReason", "Tapis job finished but the job wrapper recorded no exit status")
			return ad, nil
		}
		return nil, err
	}

	outputs := n.Outputs
	if n.All {
		extra, err := b.newFiles(ctx, n)
		if err != nil {
			return nil, err
		}
		outputs = append(outputs, extra...)
	}
	var missing []string
	for _, o := range outputs {
		if err := b.fetch(ctx, n.System, path.Join(n.Dir, o.Remote), o.Local); err != nil {
			if tapis.IsNotFound(err) {
				// The starter lets a missing stdout/stderr slide; a
				// missing transfer_output_files entry is a hold.
				if o.Remote == jobspec.StdoutName || o.Remote == jobspec.StderrName {
					continue
				}
				missing = append(missing, o.Remote)
				continue
			}
			return nil, fmt.Errorf("fetching %s: %w", o.Remote, err)
		}
	}
	if len(missing) > 0 {
		ad.InsertAttr("JobStatus", blah.StatusHeld)
		ad.InsertAttrString("HoldReason", flatten("Output files missing on the execution system: "+strings.Join(missing, ", ")))
		return ad, nil
	}

	ad.InsertAttr("JobStatus", blah.StatusCompleted)
	ad.InsertAttr("ExitCode", int64(rc))
	ad.InsertAttrBool("ExitBySignal", false)
	if job.RemoteStarted != "" && job.RemoteEnded != "" {
		t0, e0 := time.Parse(time.RFC3339Nano, job.RemoteStarted)
		t1, e1 := time.Parse(time.RFC3339Nano, job.RemoteEnded)
		if e0 == nil && e1 == nil && t1.After(t0) {
			ad.InsertAttrFloat("RemoteWallClockTime", t1.Sub(t0).Seconds())
		}
	}
	b.saveState(job.UUID, ad)
	if b.cfg.Cleanup {
		b.removeDir(n.System, n.Dir)
	}
	return ad, nil
}

// newFiles lists the top-level files in the job directory that are neither
// inputs nor files the GAHP or Tapis put there, as HTCondor does when
// transfer_output_files is not set.
// plainName reports whether a name from a remote listing is a plain file
// name, safe to join to a local directory.
func plainName(n string) bool {
	return n != "" && n != "." && n != ".." && !strings.ContainsAny(n, "/\\\x00")
}

func (b *Backend) newFiles(ctx context.Context, n *notes) ([]jobspec.Output, error) {
	ents, err := b.c.ListFiles(ctx, n.System, n.Dir)
	if err != nil {
		return nil, err
	}
	skip := map[string]bool{}
	for _, in := range n.Inputs {
		skip[in] = true
	}
	var out []jobspec.Output
	for _, e := range ents {
		if e.IsDir() || skip[e.Name] || internalName(e.Name) || !plainName(e.Name) {
			continue
		}
		dup := false
		for _, o := range n.Outputs {
			if o.Remote == e.Name {
				dup = true
			}
		}
		if !dup {
			out = append(out, jobspec.Output{Remote: e.Name, Local: filepath.Join(n.Iwd, e.Name)})
		}
	}
	return out, nil
}

func internalName(name string) bool {
	switch name {
	case jobspec.WrapperName, jobspec.ExitStatusName, jobspec.StdoutName, jobspec.StderrName,
		".htcondor_stdin", "tapisjob.sh", "tapisjob.env", "tapisjob.out", "tapisjob.exitcode",
		"tapisjob_app.sh", "tapisjob.manifest":
		return true
	}
	return false
}

func (b *Backend) readExitStatus(ctx context.Context, n *notes) (int, error) {
	if err := b.acquire(ctx); err != nil {
		return 0, err
	}
	defer b.release()
	r, err := b.c.Download(ctx, n.System, path.Join(n.Dir, jobspec.ExitStatusName))
	if err != nil {
		return 0, err
	}
	defer r.Close()
	raw, err := io.ReadAll(io.LimitReader(r, 64))
	if err != nil {
		return 0, err
	}
	rc, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil {
		return 0, fmt.Errorf("bad exit status %q", raw)
	}
	return rc, nil
}

// fetch downloads a remote file or directory tree to local.
func (b *Backend) fetch(ctx context.Context, system, remote, local string) error {
	ents, err := b.c.ListFiles(ctx, system, remote)
	if err != nil {
		return err
	}
	// Listing a file returns that one file; listing a directory returns
	// its entries, whose paths are one level deeper.
	if len(ents) == 1 && !ents[0].IsDir() && samePath(ents[0].Path, remote) {
		return b.fetchFile(ctx, system, remote, local)
	}
	// A directory (possibly empty).
	if err := os.MkdirAll(local, 0o755); err != nil {
		return err
	}
	for _, e := range ents {
		// Names come from the remote system; never let one climb out of
		// the destination directory.
		if e.Name == "" || e.Name == "." || e.Name == ".." || strings.ContainsAny(e.Name, "/\\") {
			return fmt.Errorf("refusing remote entry name %q in %s", e.Name, remote)
		}
		sub := path.Join(remote, e.Name)
		dst := filepath.Join(local, e.Name)
		if e.IsDir() {
			if err := b.fetch(ctx, system, sub, dst); err != nil {
				return err
			}
		} else if err := b.fetchFile(ctx, system, sub, dst); err != nil {
			return err
		}
	}
	return nil
}

func samePath(a, b string) bool {
	return path.Clean("/"+a) == path.Clean("/"+b)
}

func (b *Backend) fetchFile(ctx context.Context, system, remote, local string) error {
	if err := b.acquire(ctx); err != nil {
		return err
	}
	defer b.release()
	r, err := b.c.Download(ctx, system, remote)
	if err != nil {
		return err
	}
	defer r.Close()
	if err := os.MkdirAll(filepath.Dir(local), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(local), ".tapis_gahp-*")
	if err != nil {
		return err
	}
	if _, err := io.Copy(tmp, r); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	mode := b.cfg.FileMode
	if st, err := os.Stat(local); err == nil && st.Mode().IsRegular() {
		mode = st.Mode().Perm() // keep the permissions of a file being replaced
	}
	if err := os.Chmod(tmp.Name(), mode); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	if err := os.Rename(tmp.Name(), local); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	return nil
}

// Cancel implements blah.Backend. It also removes the remote job directory,
// once Tapis has finished with it.
func (b *Backend) Cancel(ctx context.Context, id string) error {
	ref, err := parseAnyID(id)
	if err != nil {
		return err
	}
	if ref.hash != "" {
		return b.cancelStaging(ctx, ref)
	}
	return b.cancelUUID(ctx, ref.uuid, ref.jc)
}

func (b *Backend) cancelUUID(ctx context.Context, uuid string, jc jobContext) error {
	b, err := b.forJob(uuid, jc)
	if err != nil {
		return err
	}
	job, err := b.c.GetJob(ctx, uuid)
	if err != nil {
		if tapis.IsNotFound(err) {
			return nil
		}
		return err
	}
	if !tapis.IsTerminal(job.Status) {
		if err := b.c.CancelJob(ctx, uuid); err != nil {
			return fmt.Errorf("cancelling Tapis job %s: %w", uuid, err)
		}
	}
	if b.cfg.Cleanup {
		if n, err := parseNotes(job); err == nil {
			b.background(func(bctx context.Context) { b.cleanupWhenDone(bctx, uuid, n) })
		}
	}
	return nil
}

// cleanupWhenDone waits (up to an hour) for a job to reach a terminal state
// and then deletes its remote directory.
func (b *Backend) cleanupWhenDone(ctx context.Context, uuid string, n *notes) {
	deadline := time.Now().Add(time.Hour)
	for time.Now().Before(deadline) {
		job, err := b.c.GetJob(ctx, uuid)
		if err == nil && tapis.IsTerminal(job.Status) {
			b.removeDir(n.System, n.Dir)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(10 * time.Second):
		}
	}
	b.log.Warn("job did not finish after cancel; leaving its directory", "uuid", uuid, "dir", n.Dir)
}

// Ping implements blah.Backend.
func (b *Backend) Ping(ctx context.Context, lrms string) error {
	// Without a GAHP-wide credential there is nothing to check with: each
	// job brings its own.
	if b.cfg.ExecSystemID == "" || b.cfg.NoDefaultCredential {
		return nil
	}
	sys, err := b.c.GetSystem(ctx, b.cfg.ExecSystemID)
	if errors.Is(err, tapiscred.ErrNoCredential) {
		// The user has not stored a credential yet. That is not the
		// resource being down: a failed ping would leave jobs idle with
		// no explanation, where a failed submit holds them with one.
		b.log.Info("ping: no credential stored yet", "err", err)
		return nil
	}
	if err != nil {
		return err
	}
	if !sys.Enabled {
		return fmt.Errorf("Tapis system %s is disabled", sys.ID)
	}
	return nil
}

// ---- local state ----

func (b *Backend) statePath(uuid string) string {
	if b.cfg.StateDir == "" {
		return ""
	}
	return filepath.Join(b.cfg.StateDir, uuid+".ad")
}

func (b *Backend) loadState(uuid string) *classad.ClassAd {
	p := b.statePath(uuid)
	if p == "" {
		return nil
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		return nil
	}
	ad, err := classad.Parse(string(raw))
	if err != nil {
		return nil
	}
	return ad
}

func (b *Backend) saveState(uuid string, ad *classad.ClassAd) {
	p := b.statePath(uuid)
	if p == "" {
		return
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		b.log.Warn("state dir", "err", err)
		return
	}
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, []byte(ad.String()), 0o600); err != nil {
		b.log.Warn("saving state", "err", err)
		return
	}
	_ = os.Rename(tmp, p)
}

// PruneState removes state records older than age: finished jobs and
// staging records.
func (b *Backend) PruneState(age time.Duration) {
	if b.cfg.StateDir == "" {
		return
	}
	ents, err := os.ReadDir(b.cfg.StateDir)
	if err != nil {
		return
	}
	for _, e := range ents {
		// Only the GAHP's own records: the directory may be shared.
		n := e.Name()
		if !strings.HasSuffix(n, ".ad") && !strings.HasSuffix(n, ".ad.tmp") && !strings.HasSuffix(n, ".cred") &&
			!strings.HasSuffix(n, stagingSuffix) && !strings.Contains(n, stagingSuffix+".tmp-") {
			continue
		}
		if info, err := e.Info(); err == nil && e.Type().IsRegular() && time.Since(info.ModTime()) > age {
			_ = os.Remove(filepath.Join(b.cfg.StateDir, e.Name()))
		}
	}
}
