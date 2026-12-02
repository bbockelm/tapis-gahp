// Package credd keeps a Tapis credential bundle in the HTCondor credd.
//
// The bundle is stored as an OAuth service credential of the caller's own
// user, with NeedRefresh=false, so the credd writes it straight to
// SEC_CREDENTIAL_DIRECTORY_OAUTH/<user>/<service>[_<handle>].use: a
// root-owned file, mode 0600, that no credmon refreshes. Reads use
// CREDD_GET_TOKEN, which hands an authenticated, encrypted caller only its
// own credentials. Nothing is written to disk as the user.
//
// The credd deletes a user's OAuth credentials once the user has had no
// jobs for ABSENT_OWNER_LIFETIME plus SEC_CREDENTIAL_SWEEP_DELAY (65
// minutes by default), so the user must store the credential again after
// a quiet spell.
package credd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	htcondor "github.com/htcondor/golang-htcondor"
	"github.com/htcondor/golang-htcondor/config"

	"github.com/bbockelm/tapis-gahp/tapiscred"
)

// DefaultService is the credd service name the bundle is stored under. It
// is not "tapis", so it cannot collide with an OAuth credmon provider of
// that name.
const DefaultService = "tapisgahp"

// ErrNotStored means the credd holds no bundle for the caller. It wraps
// tapiscred.ErrNoCredential.
var ErrNotStored = fmt.Errorf("%w in the credd", tapiscred.ErrNoCredential)

// Store is a tapiscred.Store in the local credd.
type Store struct {
	// Service and Handle name the credential; Service defaults to
	// DefaultService.
	Service string
	Handle  string
	// Config locates the credd (CREDD_ADDRESS_FILE, then CREDD_HOST) and
	// sets the security policy used to reach it.
	Config *config.Config
	// Address, if set, overrides Config's credd location.
	Address string
}

var _ tapiscred.Store = (*Store)(nil)

func (s *Store) service() string {
	if s.Service == "" {
		return DefaultService
	}
	return s.Service
}

// String names the credential, e.g. "the credd (service tapisgahp)".
func (s *Store) String() string {
	return "the credd (" + s.describe() + ")"
}

func (s *Store) describe() string {
	if s.Handle != "" {
		return "service " + s.service() + ", handle " + s.Handle
	}
	return "service " + s.service()
}

// loginCommand is the command that stores this credential.
func (s *Store) loginCommand() string {
	cmd := "htcondor-tapis login --credd"
	if s.service() != DefaultService {
		cmd += " --credd-service " + s.service()
	}
	if s.Handle != "" {
		cmd += " --credd-handle " + s.Handle
	}
	return cmd
}

// name is the credd's file name for the credential.
func (s *Store) name() string {
	if s.Handle != "" {
		return s.service() + "_" + s.Handle
	}
	return s.service()
}

func (s *Store) client() (*htcondor.CedarCredd, error) {
	addr := s.Address
	if addr == "" {
		if s.Config == nil {
			return nil, errors.New("credd store: no HTCondor configuration to locate the credd")
		}
		resolve, _, err := htcondor.LocalDaemonAddress(s.Config, "CREDD")
		if err != nil {
			return nil, err
		}
		if addr, err = resolve(); err != nil {
			return nil, fmt.Errorf("locating the credd: %w", err)
		}
	}
	c := htcondor.NewCedarCredd(addr)
	if s.Config != nil {
		c = c.WithConfig(s.Config)
	}
	return c, nil
}

// Load fetches the bundle.
func (s *Store) Load(ctx context.Context) (*tapiscred.Bundle, error) {
	raw, err := s.loadRaw(ctx)
	if err != nil {
		return nil, err
	}
	return tapiscred.ParseBundle(raw, s.String())
}

// loadRaw fetches the stored document, whatever it holds.
func (s *Store) loadRaw(ctx context.Context) ([]byte, error) {
	c, err := s.client()
	if err != nil {
		return nil, err
	}
	raw, err := c.GetCredential(ctx, htcondor.CredTypeOAuth, s.service(), s.Handle, "")
	if errors.Is(err, htcondor.ErrCredentialNotFound) {
		return nil, fmt.Errorf("%w (%s); store one with `%s`", ErrNotStored, s.describe(), s.loginCommand())
	}
	if err != nil {
		return nil, fmt.Errorf("reading the Tapis credential from %s: %w", s, err)
	}
	return raw, nil
}

// Save stores the bundle, replacing any earlier one.
func (s *Store) Save(ctx context.Context, b *tapiscred.Bundle) error {
	c, err := s.client()
	if err != nil {
		return err
	}
	raw, err := b.Marshal()
	if err != nil {
		return err
	}
	// One line: the credd returns it inside a ClassAd string, and a
	// newline there does not survive the trip.
	var compact bytes.Buffer
	if err := json.Compact(&compact, raw); err != nil {
		return err
	}
	raw = compact.Bytes()
	noRefresh := false
	if err := c.PutServiceCred(ctx, htcondor.CredTypeOAuth, raw, s.service(), s.Handle, "", &noRefresh); err != nil {
		return fmt.Errorf("storing the Tapis credential in %s: %w", s, err)
	}
	return nil
}

// Delete removes the bundle.
func (s *Store) Delete(ctx context.Context) error {
	c, err := s.client()
	if err != nil {
		return err
	}
	return c.DeleteServiceCred(ctx, htcondor.CredTypeOAuth, s.service(), s.Handle, "")
}

// Lock does nothing. Processes sharing a credd bundle refresh
// independently and the last save wins; that is safe because a Tapis
// refresh does not invalidate the refresh token it was made with.
func (s *Store) Lock(context.Context) (func(), error) { return func() {}, nil }
