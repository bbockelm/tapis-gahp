package backend

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/bbockelm/tapis-gahp/internal/setup"
	"github.com/bbockelm/tapis-gahp/tapis"
	"github.com/bbockelm/tapis-gahp/tapiscred"
)

// setupCheckTTL is how long a setup that succeeded is trusted before a
// submit checks it again.
const setupCheckTTL = time.Hour

// autoSetups serializes setups per tenant and Tapis user, and remembers
// the ones that succeeded.
type autoSetups struct {
	mu    sync.Mutex
	gates map[string]chan struct{} // by tenant and user: one setup at a time
	done  map[string]time.Time     // by tenant, user, system and app: when it last succeeded
}

func (a *autoSetups) gate(key string) chan struct{} {
	a.mu.Lock()
	defer a.mu.Unlock()
	g, ok := a.gates[key]
	if !ok {
		g = make(chan struct{}, 1)
		a.gates[key] = g
	}
	return g
}

func (a *autoSetups) fresh(key string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	t, ok := a.done[key]
	return ok && time.Since(t) < setupCheckTTL
}

func (a *autoSetups) succeeded(key string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.done[key] = time.Now()
}

// ensureSetup makes sure the job owner's execution system, SSH credential
// and runner app exist, making what is missing as htcondor-tapis setup
// does: the system is copied from `from`, with rootDir `root`. An existing
// system keeps its own rootDir, so root is needed only to create one.
//
// Setups for one Tapis user are serialized, within this GAHP and, through
// a lock file in the state directory, across GAHPs, so concurrent submits
// do not race to create the same system or app. The returned error is the
// job's hold reason.
func (b *Backend) ensureSetup(ctx context.Context, from, root, user, system, app string) error {
	tenant := strings.TrimRight(b.c.BaseURL, "/")
	userKey := tenant + "\x00" + user
	doneKey := userKey + "\x00" + system + "\x00" + app
	if b.setups.fresh(doneKey) {
		return nil
	}
	gate := b.setups.gate(userKey)
	if err := acquire(ctx, gate); err != nil {
		return fmt.Errorf("waiting for another submit's Tapis setup: %w", err)
	}
	defer func() { <-gate }()
	if b.setups.fresh(doneKey) {
		return nil
	}
	if b.cfg.StateDir != "" {
		sum := sha256.Sum256([]byte(userKey))
		lock := filepath.Join(b.cfg.StateDir, "setup-"+hex.EncodeToString(sum[:8])+".lock")
		_ = os.MkdirAll(b.cfg.StateDir, 0o700)
		unlock, err := tapiscred.LockFile(lock)
		if err != nil {
			b.log.Warn("could not lock the Tapis setup; continuing without", "lock", lock, "err", err)
		} else {
			defer unlock()
		}
	}

	what := fmt.Sprintf("setting up Tapis for %s (system %s copied from %s, app %s)", user, system, from, app)
	o := setup.Options{User: user, System: system, From: from, RootDir: root, App: app,
		Log: logWriter{b.log.With("tenant", tenant, "user", user)}}
	var have struct {
		RootDir string `json:"rootDir"`
	}
	err := b.c.Call(ctx, http.MethodGet, "/v3/systems/"+url.PathEscape(system), nil, &have)
	switch {
	case err == nil:
		if have.RootDir != "" {
			o.RootDir = have.RootDir
		}
	case tapis.IsNotFound(err):
		if root == "" {
			return fmt.Errorf("%s: system %s does not exist, and making it needs its root directory: set +remote_TapisSetupRoot to your $SCRATCH on the system", what, system)
		}
	default:
		return fmt.Errorf("%s: reading system %s: %w", what, system, err)
	}
	if o.RootDir == "" {
		return fmt.Errorf("%s: system %s has no rootDir; set +remote_TapisSetupRoot", what, system)
	}
	if _, err := setup.Run(ctx, b.c, o); err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	b.setups.succeeded(doneKey)
	return nil
}

// logWriter turns setup's progress lines into log records.
type logWriter struct{ log *slog.Logger }

func (w logWriter) Write(p []byte) (int, error) {
	for _, line := range strings.Split(strings.TrimRight(string(p), "\n"), "\n") {
		if line != "" {
			w.log.Info("tapis setup: " + line)
		}
	}
	return len(p), nil
}
