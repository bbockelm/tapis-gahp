package tapis

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

// A redirect to another host must not carry the token there.
func TestRedirectStaysOnTheTenant(t *testing.T) {
	var leaked atomic.Int64
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Tapis-Token") != "" {
			leaked.Add(1)
		}
		w.Write([]byte(`{"status":"success","result":[]}`))
	}))
	defer other.Close()
	tenant := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer tenant.Close()
	c := New(tenant.URL, StaticToken("ACCESS-TOKEN"))
	if err := c.call(context.Background(), http.MethodGet, "/v3/jobs/list", nil, nil); err == nil {
		t.Error("a cross-host redirect was followed")
	}
	if n := leaked.Load(); n != 0 {
		t.Errorf("the token reached the other host %d times", n)
	}
}
