package setup

import "testing"

func TestRootFromExecDir(t *testing.T) {
	const u = "4b88f7dd-e596-4766-badf-e677f3fca6f5-007"
	for _, tc := range []struct {
		dir, uuid, root string
		ok              bool
	}{
		// What TACC's Tapis answered for a job on a system rooted at /.
		{"/scratch/02597/bbockelm/" + probeDirName + "/" + u + "/jobs/" + u, u, "/scratch/02597/bbockelm", true},
		{"//scratch/0001/alice/" + probeDirName + "/" + u + "/jobs/" + u + "/", u, "/scratch/0001/alice", true},
		{"/" + probeDirName + "/" + u + "/jobs/" + u, u, "", false},          // $SCRATCH empty
		{"/scratch/a/tapis/" + u + "/jobs/" + u, u, "", false},               // not our working dir
		{"/scratch/a/" + probeDirName + "/other/jobs/" + u, u, "", false},    // another job's
		{"scratch/a/" + probeDirName + "/" + u + "/jobs/" + u, u, "", false}, // relative
		{"", u, "", false},
	} {
		root, ok := rootFromExecDir(tc.dir, tc.uuid)
		if root != tc.root || ok != tc.ok {
			t.Errorf("rootFromExecDir(%q) = %q, %v; want %q, %v", tc.dir, root, ok, tc.root, tc.ok)
		}
	}
}
