package backend

import (
	"strings"
	"testing"
)

func TestJobIDRoundTrip(t *testing.T) {
	for _, jc := range []jobContext{
		{},
		{BaseURL: "https://a.tapis.io"},
		{BaseURL: "https://a.tapis.io", TokenFile: "/fe/x y&z=1?/tok"},
		{CreddService: "tapisgahp", CreddHandle: "frontend_1"},
		{CreddHandle: "fe2"},
	} {
		id := jobIDWith("0b1c-007", jc)
		uuid, got, err := parseJobID(id)
		if err != nil || uuid != "0b1c-007" || got != jc {
			t.Errorf("%+v -> %q -> %q %+v %v", jc, id, uuid, got, err)
		}
	}
	if id := jobIDWith("u", jobContext{}); id != "tapis/u" {
		t.Errorf("default context id %q", id)
	}
	for _, bad := range []string{"tapis/u?file=relative", "tapis/u?base=ftp://x", "tapis/u?file=/a&credd=s", "slurm/u", "tapis/", "tapis/u?%zz"} {
		if _, _, err := parseJobID(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestStagingIDs(t *testing.T) {
	h := "0123456789abcdef0123456789abcdef01234567"
	for _, jc := range []jobContext{{}, {BaseURL: "https://a.tapis.io", TokenFile: "/fe/tok"}, {CreddHandle: "fe2"}} {
		id := stagingIDWith(h, jc)
		ref, err := parseAnyID(id)
		if err != nil || ref.hash != h || ref.uuid != "" || ref.jc != jc {
			t.Errorf("%+v -> %q -> %+v %v", jc, id, ref, err)
		}
		// A provisional id names no Tapis job.
		if _, err := ParseJobID(id); err == nil {
			t.Errorf("ParseJobID accepted %q", id)
		}
	}
	if id := stagingIDWith(h, jobContext{}); id != "tapis/staging/"+h {
		t.Errorf("default context id %q", id)
	}
	// Tapis job ids parse as before, including one whose uuid is "staging".
	for _, id := range []string{"tapis/0b1c-007", "tapis/staging", "tapis/u?credd=s&handle=h"} {
		if ref, err := parseAnyID(id); err != nil || ref.uuid == "" || ref.hash != "" {
			t.Errorf("%q -> %+v %v", id, ref, err)
		}
	}
	for _, bad := range []string{"tapis/staging/", "tapis/staging/xyz", "tapis/staging/" + h + "0", "tapis/staging/" + strings.ToUpper(h), "tapis/staging/" + h + "?file=rel"} {
		if _, err := parseAnyID(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}
