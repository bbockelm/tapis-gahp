package backend

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/bbockelm/golang-gahp/blah"
	"github.com/bbockelm/tapis-gahp/internal/jobspec"
	"github.com/bbockelm/tapis-gahp/tapis"
)

// Background staging. Submit uploads a job's files and submits its Tapis
// job within TAPIS_GAHP_SUBMIT_TIMEOUT when it can. When it cannot, the
// staging continues detached from the request, Submit returns a
// provisional id (tapis/staging/<submit-key hash>), and a staging record in
// TAPIS_GAHP_STATE_DIR follows it: staging, submitted (with the Tapis
// uuid), failed (with the reason) or cancelled. Status and cancel of a
// provisional id go through the record, and a GAHP that finds a record
// still staging, with no staging of its own under way, resumes it.

const (
	stateStaging   = "staging"
	stateSubmitted = "submitted"
	stateFailed    = "failed"
	stateCancelled = "cancelled"
)

// stagingRecord is a provisional job's record in the state directory. It
// names the job's credential (a file path or a credd handle) and never
// holds one.
type stagingRecord struct {
	Version int        `json:"version"`
	ID      string     `json:"id"`
	Key     string     `json:"key"`
	Context jobContext `json:"context"`
	// Ad is the submit ad, from which a resumed staging rebuilds the job.
	Ad         string `json:"ad,omitempty"`
	System     string `json:"system,omitempty"`
	App        string `json:"app,omitempty"`
	AppVersion string `json:"appVersion,omitempty"`
	Dir        string `json:"dir,omitempty"`
	State      string `json:"state"`
	UUID       string `json:"uuid,omitempty"`
	Reason     string `json:"reason,omitempty"`
}

// stagingRun is a staging under way in this GAHP.
type stagingRun struct {
	hash   string // "" for a job with no submit key
	id     string // its provisional job id
	rec    stagingRecord
	cancel context.CancelFunc
	done   chan struct{}

	mu        sync.Mutex
	detached  bool // the provisional id was returned; the record is the truth
	cancelled bool // Cancel stopped it, and cleans up after it
	uuid      string
	err       error
}

// startStaging starts p's staging, or returns the one under way for the
// same submit key.
func (b *Backend) startStaging(p *plan, detached bool) *stagingRun {
	rec := stagingRecord{Version: 1, ID: stagingIDWith(p.hash, p.jc), Key: p.key, Context: p.jc, Ad: p.ad,
		System: p.system, App: p.appID, AppVersion: p.appVersion, Dir: p.dir, State: stateStaging}
	ctx, cancel := context.WithCancel(b.ctx)
	r := &stagingRun{hash: p.hash, id: rec.ID, rec: rec, cancel: cancel, done: make(chan struct{}), detached: detached}
	if p.hash != "" {
		b.mu.Lock()
		if cur := b.stagings[p.hash]; cur != nil {
			b.mu.Unlock()
			cancel()
			return cur
		}
		b.stagings[p.hash] = r
		b.mu.Unlock()
	}
	b.background(func(context.Context) {
		defer cancel()
		uuid, err := b.stageAndSubmit(ctx, p)
		b.settle(r, uuid, err)
	})
	return r
}

// settle records a finished staging: in the staging record once Submit
// has returned the provisional id, otherwise only for Submit to return.
func (b *Backend) settle(r *stagingRun, uuid string, err error) {
	r.mu.Lock()
	r.uuid, r.err = uuid, err
	// At shutdown a failed staging stays "staging", for the next GAHP.
	if r.detached && !r.cancelled && (err == nil || b.ctx.Err() == nil) {
		rec := r.rec
		if err == nil {
			rec.State, rec.UUID = stateSubmitted, uuid
			b.log.Info("background staging done", "id", r.id, "uuid", uuid)
		} else {
			rec.State, rec.Reason = stateFailed, err.Error()
			if !strings.HasPrefix(rec.Reason, "staging inputs") {
				rec.Reason = "staging inputs failed: " + rec.Reason
			}
			b.log.Warn("background staging failed", "id", r.id, "err", err)
		}
		if err := b.saveRecord(r.hash, rec); err != nil {
			b.log.Warn("saving staging record", "id", r.id, "err", err)
		}
	}
	close(r.done)
	r.mu.Unlock()
	if r.hash != "" {
		b.mu.Lock()
		if b.stagings[r.hash] == r {
			delete(b.stagings, r.hash)
		}
		b.mu.Unlock()
	}
}

// await waits for a staging within Submit's deadline. Past it, the staging
// continues in the background and the provisional id is returned.
func (b *Backend) await(ctx context.Context, r *stagingRun) (string, error) {
	r.mu.Lock()
	detached := r.detached
	r.mu.Unlock()
	if !detached {
		select {
		case <-r.done:
		case <-ctx.Done():
		}
	}
	r.mu.Lock()
	if r.detached {
		r.mu.Unlock()
		return r.id, nil
	}
	if isDone(r.done) {
		r.mu.Unlock()
		if r.err != nil {
			return "", r.err
		}
		return jobIDWith(r.uuid, r.rec.Context), nil
	}
	err := errors.New("the submit ad has no JobDirectory")
	if r.hash != "" {
		err = b.saveRecord(r.hash, r.rec)
	}
	if err == nil {
		r.detached = true
		r.mu.Unlock()
		b.log.Info("inputs still uploading; staging continues in the background", "id", r.id)
		return r.id, nil
	}
	r.mu.Unlock()
	r.cancel()
	<-r.done
	if r.err == nil {
		return jobIDWith(r.uuid, r.rec.Context), nil
	}
	return "", fmt.Errorf("staging inputs took longer than %v (TAPIS_GAHP_SUBMIT_TIMEOUT) and cannot continue in the background (%v); send large inputs as URLs", b.cfg.SubmitTimeout, err)
}

func (b *Backend) activeStaging(hash string) *stagingRun {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.stagings[hash]
}

// existingStaging returns the staging under way for a repeated submit,
// resuming one an earlier GAHP left unfinished; nil if there is none.
func (b *Backend) existingStaging(key, hash string) *stagingRun {
	if r := b.activeStaging(hash); r != nil {
		if r.rec.Key == key {
			return r
		}
		return nil
	}
	rec, ok := b.loadRecord(hash)
	if !ok || rec.Key != key || rec.State != stateStaging {
		return nil
	}
	r, _ := b.resume(hash)
	return r
}

// resume restarts the staging that hash's record describes, unless one is
// under way or the record is no longer staging (nil, nil). A record that
// cannot be resumed is marked failed.
func (b *Backend) resume(hash string) (*stagingRun, error) {
	b.recMu.Lock()
	defer b.recMu.Unlock()
	if r := b.activeStaging(hash); r != nil {
		return r, nil
	}
	rec, ok := b.loadRecord(hash)
	if !ok || rec.State != stateStaging {
		return nil, nil
	}
	p, view, err := b.planFromRecord(hash, rec)
	if err != nil {
		rec.State, rec.Reason = stateFailed, "staging inputs failed: resuming after a restart: "+err.Error()
		if err := b.saveRecord(hash, rec); err != nil {
			b.log.Warn("saving staging record", "id", rec.ID, "err", err)
		}
		return nil, errors.New(rec.Reason)
	}
	b.log.Info("resuming staging", "id", rec.ID, "dir", rec.Dir)
	return view.startStaging(p, true), nil
}

func (b *Backend) planFromRecord(hash string, rec stagingRecord) (*plan, *Backend, error) {
	if rec.Ad == "" || rec.Dir == "" || rec.System == "" || rec.App == "" {
		return nil, nil, errors.New("the staging record is incomplete")
	}
	ad, err := classad.Parse(rec.Ad)
	if err != nil {
		return nil, nil, fmt.Errorf("parsing the recorded submit ad: %w", err)
	}
	spec, err := jobspec.Parse(ad)
	if err != nil {
		return nil, nil, err
	}
	spec.FindPrivateInputs()
	view, err := b.withContext(rec.Context)
	if err != nil {
		return nil, nil, err
	}
	return &plan{spec: spec, ad: rec.Ad, jc: rec.Context, key: rec.Key, hash: hash, system: rec.System,
		appID: rec.App, appVersion: rec.AppVersion, dir: rec.Dir, resumed: true}, view, nil
}

// stagingStatus is the status of a provisional id.
func (b *Backend) stagingStatus(ctx context.Context, id string, ref jobRef) (*classad.ClassAd, error) {
	if b.activeStaging(ref.hash) != nil {
		return stagingAd(), nil
	}
	rec, ok := b.loadRecord(ref.hash)
	if !ok {
		return b.statusWithoutRecord(ctx, id, ref)
	}
	switch rec.State {
	case stateStaging:
		r, err := b.resume(ref.hash)
		if err != nil {
			return heldAd(flatten(err.Error())), nil
		}
		if r == nil {
			return b.stagingStatus(ctx, id, ref) // the record changed meanwhile
		}
		return stagingAd(), nil
	case stateSubmitted:
		return b.statusUUID(ctx, id, rec.UUID, ref.jc)
	case stateFailed:
		return heldAd(flatten(rec.Reason)), nil
	case stateCancelled:
		ad := classad.New()
		ad.InsertAttr("JobStatus", blah.StatusRemoved)
		return ad, nil
	}
	return nil, fmt.Errorf("staging record of %s has unknown state %q", id, rec.State)
}

// statusWithoutRecord finds the Tapis job of a provisional id whose record
// is gone, as when the state directory was lost: the job's tag holds the
// submit-key hash. A job found is recorded, so later polls need no search.
func (b *Backend) statusWithoutRecord(ctx context.Context, id string, ref jobRef) (*classad.ClassAd, error) {
	view, err := b.withContext(ref.jc)
	if err != nil {
		return nil, err
	}
	job, n, err := view.newestWithHash(ctx, ref.hash)
	if err != nil {
		return nil, fmt.Errorf("looking for the Tapis job of %s: %w", id, err)
	}
	if job == nil {
		return heldAd("tapis_gahp has no record of staging this job's inputs (TAPIS_GAHP_STATE_DIR) and Tapis has no job for it; release the job to submit it again"), nil
	}
	rec := stagingRecord{Version: 1, ID: stagingIDWith(ref.hash, ref.jc), Key: n.Key, Context: ref.jc,
		System: n.System, Dir: n.Dir, State: stateSubmitted, UUID: job.UUID}
	if err := b.saveRecord(ref.hash, rec); err != nil {
		b.log.Warn("saving staging record", "id", id, "err", err)
	}
	return b.statusUUID(ctx, id, job.UUID, ref.jc)
}

// cancelStaging cancels a provisional id: it stops the staging, cancels
// the Tapis job if one was submitted, and removes the remote directory.
func (b *Backend) cancelStaging(ctx context.Context, ref jobRef) error {
	hash := ref.hash
	// Mark the record first, so that no status resumes the staging.
	b.recMu.Lock()
	r := b.activeStaging(hash)
	rec, haveRec := b.loadRecord(hash)
	if r != nil {
		r.mu.Lock()
		r.cancelled = true
		if !haveRec {
			rec, haveRec = r.rec, true
		}
		r.mu.Unlock()
	}
	if haveRec {
		rec.State = stateCancelled
		if err := b.saveRecord(hash, rec); err != nil {
			b.log.Warn("saving staging record", "id", rec.ID, "err", err)
		}
	}
	b.recMu.Unlock()

	uuid := rec.UUID
	if r != nil {
		r.cancel()
		select {
		case <-r.done:
		case <-ctx.Done():
			return ctx.Err()
		}
		if r.err == nil {
			uuid = r.uuid
		}
	}
	view, err := b.withContext(ref.jc)
	if err != nil {
		return err
	}
	if uuid == "" {
		// A job submitted just as the staging stopped, or by an earlier
		// GAHP that did not record it.
		switch {
		case haveRec && rec.Key != "" && rec.Dir != "":
			uuid, err = view.findAttempt(ctx, &plan{key: rec.Key, hash: hash, dir: rec.Dir})
		case !haveRec:
			var job *tapis.Job
			if job, _, err = view.newestWithHash(ctx, hash); job != nil {
				uuid = job.UUID
			}
		}
		if err != nil {
			return fmt.Errorf("looking for the Tapis job of %s: %w", stagingIDWith(hash, ref.jc), err)
		}
	}
	if uuid != "" {
		if err := b.cancelUUID(ctx, uuid, ref.jc); err != nil {
			return err
		}
	} else if haveRec && rec.System != "" && rec.Dir != "" {
		view.removeDir(rec.System, rec.Dir)
	}
	if haveRec && uuid != rec.UUID {
		rec.UUID = uuid
		if err := b.saveRecord(hash, rec); err != nil {
			b.log.Warn("saving staging record", "id", rec.ID, "err", err)
		}
	}
	return nil
}

// taggedJobs returns the Tapis jobs, in any state, tagged with a
// submit-key hash, with their notes.
func (b *Backend) taggedJobs(ctx context.Context, hash string) ([]*tapis.Job, []*notes, error) {
	found, err := b.c.SearchJobs(ctx, url.Values{"tags.contains": {keyTagPrefix + hash}})
	if err != nil {
		return nil, nil, err
	}
	var jobs []*tapis.Job
	var ns []*notes
	for _, s := range found {
		if !uuidRE.MatchString(s.UUID) {
			continue
		}
		job, err := b.c.GetJob(ctx, s.UUID)
		if tapis.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		if n, err := parseNotes(job); err == nil {
			jobs, ns = append(jobs, job), append(ns, n)
		}
	}
	return jobs, ns, nil
}

// findAttempt returns the Tapis job this staging (its key and directory)
// submitted, if any.
func (b *Backend) findAttempt(ctx context.Context, p *plan) (string, error) {
	jobs, ns, err := b.taggedJobs(ctx, p.hash)
	if err != nil {
		return "", err
	}
	for i, job := range jobs {
		if ns[i].Key == p.key && ns[i].Dir == p.dir {
			return job.UUID, nil
		}
	}
	return "", nil
}

// newestWithHash returns the most recently created Tapis job whose submit
// key has this hash, if any.
func (b *Backend) newestWithHash(ctx context.Context, hash string) (*tapis.Job, *notes, error) {
	jobs, ns, err := b.taggedJobs(ctx, hash)
	if err != nil {
		return nil, nil, err
	}
	var best *tapis.Job
	var bestNotes *notes
	var bestAt time.Time
	for i, job := range jobs {
		if keyHash(ns[i].Key) != hash {
			continue
		}
		at, _ := time.Parse(time.RFC3339Nano, job.Created)
		if best == nil || at.After(bestAt) {
			best, bestNotes, bestAt = job, ns[i], at
		}
	}
	return best, bestNotes, nil
}

// keyHash is blah.SubmitKey's hash of key.
func keyHash(key string) string {
	ad := classad.New()
	ad.InsertAttrString("JobDirectory", key)
	_, h, _ := blah.SubmitKey(ad)
	return h
}

func stagingAd() *classad.ClassAd {
	ad := classad.New()
	ad.InsertAttr("JobStatus", blah.StatusIdle)
	return ad
}

func heldAd(reason string) *classad.ClassAd {
	ad := classad.New()
	ad.InsertAttr("JobStatus", blah.StatusHeld)
	ad.InsertAttrString("HoldReason", reason)
	return ad
}

// ---- staging records ----

const stagingSuffix = ".staging"

func (b *Backend) recordPath(hash string) string {
	if b.cfg.StateDir == "" || hash == "" {
		return ""
	}
	return filepath.Join(b.cfg.StateDir, hash+stagingSuffix)
}

func (b *Backend) loadRecord(hash string) (stagingRecord, bool) {
	var rec stagingRecord
	p := b.recordPath(hash)
	if p == "" {
		return rec, false
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		return rec, false
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		b.log.Warn("unreadable staging record", "path", p, "err", err)
		return stagingRecord{}, false
	}
	return rec, true
}

// saveRecord writes a staging record atomically, mode 0600.
func (b *Backend) saveRecord(hash string, rec stagingRecord) error {
	p := b.recordPath(hash)
	if p == "" {
		return errors.New("no TAPIS_GAHP_STATE_DIR")
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(b.cfg.StateDir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(b.cfg.StateDir, hash+stagingSuffix+".tmp-*")
	if err != nil {
		return err
	}
	// CreateTemp makes the file 0600.
	if _, err := f.Write(raw); err != nil {
		f.Close()
		os.Remove(f.Name())
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(f.Name())
		return err
	}
	if err := os.Rename(f.Name(), p); err != nil {
		os.Remove(f.Name())
		return err
	}
	return nil
}
