package backend

import "testing"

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
