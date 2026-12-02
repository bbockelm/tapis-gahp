package main

import "testing"

func newSettings() *settings {
	s := &settings{flags: map[string]*string{}}
	for _, k := range knobs {
		v := ""
		s.flags[k.name] = &v
	}
	return s
}

func TestGridResourceArguments(t *testing.T) {
	s := newSettings()
	if err := applyGridResource(s, []string{"https://tacc.tapis.io/", "stampede3-{tapis_user}"}); err != nil {
		t.Fatal(err)
	}
	if got := s.get("TAPIS_GAHP_BASE_URL"); got != "https://tacc.tapis.io" {
		t.Errorf("base URL %q", got)
	}
	if got := s.get("TAPIS_GAHP_EXEC_SYSTEM"); got != "stampede3-{tapis_user}" {
		t.Errorf("system %q", got)
	}

	// A flag given explicitly wins.
	s = newSettings()
	*s.flags["TAPIS_GAHP_BASE_URL"] = "https://other.tapis.io"
	if err := applyGridResource(s, []string{"https://tacc.tapis.io"}); err != nil {
		t.Fatal(err)
	}
	if got := s.get("TAPIS_GAHP_BASE_URL"); got != "https://other.tapis.io" {
		t.Errorf("base URL %q", got)
	}

	for _, bad := range [][]string{{"tacc.tapis.io"}, {"ftp://x"}, {"https://a", "b", "c"}} {
		if err := applyGridResource(newSettings(), bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	if err := applyGridResource(newSettings(), nil); err != nil {
		t.Errorf("no arguments: %v", err)
	}
}
