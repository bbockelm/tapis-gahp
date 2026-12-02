package backend

import (
	"context"
	"net/url"
	"strings"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/bbockelm/tapis-gahp/tapis"
)

// searchChunk bounds the uuids in one search query string.
const searchChunk = 100

// StatusMany implements blah.BulkStatuser: one jobs search per credential
// (and per hundred jobs) answers the gridmanager's polls for every job that
// is queued, running or cancelled. Finished and failed jobs are left out,
// so their status comes from Status, which fetches outputs and reads the
// failure message. A credential whose search fails is left out too, and so
// is a provisional id whose Tapis job is not yet submitted: Status answers
// it from the staging record.
func (b *Backend) StatusMany(ctx context.Context, ids []string) (map[string]*classad.ClassAd, error) {
	out := map[string]*classad.ClassAd{}
	type group struct {
		c     *tapis.Client
		idFor map[string][]string // uuid -> job ids
	}
	groups := map[*tapis.Client]*group{}
	for _, id := range ids {
		ref, err := parseAnyID(id)
		if err != nil {
			continue
		}
		uuid := ref.uuid
		if ref.hash != "" {
			if b.activeStaging(ref.hash) != nil {
				continue
			}
			rec, ok := b.loadRecord(ref.hash)
			if !ok || rec.State != stateSubmitted {
				continue
			}
			uuid = rec.UUID
		}
		if ad := b.loadState(uuid); ad != nil {
			out[id] = ad
			continue
		}
		v, err := b.forJob(uuid, ref.jc)
		if err != nil {
			continue
		}
		g := groups[v.c]
		if g == nil {
			g = &group{c: v.c, idFor: map[string][]string{}}
			groups[v.c] = g
		}
		g.idFor[uuid] = append(g.idFor[uuid], id)
	}
	for _, g := range groups {
		uuids := make([]string, 0, len(g.idFor))
		for u := range g.idFor {
			uuids = append(uuids, u)
		}
		for len(uuids) > 0 {
			n := min(searchChunk, len(uuids))
			chunk := uuids[:n]
			uuids = uuids[n:]
			found, err := g.c.SearchJobs(ctx, url.Values{"uuid.in": {strings.Join(chunk, ",")}})
			if err != nil {
				b.log.Warn("bulk job status failed; these jobs fall back to one query each", "tenant", g.c.BaseURL, "jobs", len(chunk), "err", err)
				continue
			}
			for _, j := range found {
				if j.Status == tapis.StatusFinished || j.Status == tapis.StatusFailed {
					continue
				}
				for _, id := range g.idFor[j.UUID] {
					out[id] = liveAd(j.UUID, j.Status)
				}
			}
		}
	}
	return out, nil
}
