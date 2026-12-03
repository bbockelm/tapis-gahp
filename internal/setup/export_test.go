package setup

import (
	"testing"
	"time"
)

// ShortCredentialWait makes ensureAccess's waits for a new credential
// short, for the test.
func ShortCredentialWait(t *testing.T) {
	wait, max := credentialWait, credentialWaitMax
	credentialWait, credentialWaitMax = time.Millisecond, 64*time.Millisecond
	t.Cleanup(func() { credentialWait, credentialWaitMax = wait, max })
}
