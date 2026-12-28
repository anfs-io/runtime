package space

import (
	"encoding/json"
	"path/filepath"
)

// Installed is a space of wsm's projection (projection.go), a row of `wsm ls --json` as far as
// anfsd needs it: Sections is every block of the space's file but wsm's own, by its package's name
// (anfs-98gdy): anfsd reads its own (agm's is agm's projection: projection.go); Policies its rows
// of `wsm policy ls --json` (policies.go).
type Installed struct {
	Space    string                     `json:"space"`
	Status   *string                    `json:"status"`
	Dir      *string                    `json:"dir"`
	ID       *string                    `json:"id"`
	Sections map[string]json.RawMessage `json:"sections"`
	Policies []PolicyRow                `json:"policies"`
}

// Discover lists host's installed spaces with an id from the bus (look; anfs-1e99h Q6: a block is
// read only by its package, so anfsd calls no wsm): wsm's list of the spaces and its projection
// of each (its row and the policies merged down the spaces), and agm's of each space's agm block
// (projection.go). Each space is loaded from its row: its anfsd block (sections), agm's block,
// their relative paths from its dir, its anfsd.approvals as the spaces above it merge them
// (policies.go). wsm's list missing is ErrSpacesMissing: no space loads; a space's projection
// missing loads nothing of it (one route of status missing says why).
func Discover(env Env, look Lookup, host string) ([]*Space, error) {
	p, err := spacesOf(look, host)
	if err != nil {
		return nil, err
	}
	var spaces []*Space
	var pol []PolicyRow
	for _, e := range p.Spaces {
		if e.ID == "" {
			continue
		}
		r, why := spaceOf(look, host, e.ID)
		if why != "" {
			id := e.ID
			spaces = append(spaces, FromRow(Installed{Space: e.Space, ID: &id}, env, nil, why))
			continue
		}
		if r.Dir == nil || *r.Dir == "" {
			continue
		}
		if r.Status != nil && (*r.Status == "invalid" || *r.Status == "not in the source") {
			continue
		}
		agm, why := agmBlock(look, host, e.ID)
		spaces = append(spaces, FromRow(r, env, agm, why))
		pol = append(pol, r.Policies...)
	}
	// anfsd.approvals down the spaces, tightened only (policies.go)
	ApplyPolicies(spaces, pol, nil)
	return spaces, nil
}

// FromRow is the space a row of wsm's projection says (its id, dir and anfsd's block) with agm's block
// from its projection (agm; missing, why it cannot be used: then none of its routes loads, one
// route of status missing says why), parsed as the file would be: {id, anfsd: sections.anfsd,
// agm: agm} (JSON is YAML). File is the space's space.yml, for display and the policy's sha
// (internal/land).
func FromRow(r Installed, env Env, agm json.RawMessage, missing string) *Space {
	dir, id := "", ""
	if r.Dir != nil {
		dir = *r.Dir
	}
	if r.ID != nil {
		id = *r.ID
	}
	doc := map[string]json.RawMessage{}
	idJSON, _ := json.Marshal(id)
	doc["id"] = idJSON
	if v, ok := r.Sections[BlockAnfsd]; ok {
		doc[BlockAnfsd] = v
	}
	if len(agm) > 0 {
		doc[BlockAgm] = agm
	}
	b, _ := json.Marshal(doc)
	s := &Space{Path: r.Space, Dir: dir, File: filepath.Join(dir, "space.yml"), Approvals: DefaultApprovals()}
	s = parse(s, b, env)
	if missing != "" {
		s.Coordinator = nil
		s.Routes = append(s.Routes, &Route{Name: "routes", Space: s, Enabled: true, Status: StatusMissing, Reason: missing})
	}
	return s
}

// Rules is every rule of the spaces, in order.
func Rules(spaces []*Space) []*Route {
	var out []*Route
	for _, s := range spaces {
		out = append(out, s.Routes...)
	}
	return out
}
