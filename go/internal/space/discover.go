package space

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// Installed is a row of `wsm ls --json`, as far as anfsd needs it: Sections is every block of the
// space's file but wsm's own, by its package's name (anfs-98gdy): anfsd reads its own (agm's is
// agm's projection on the bus: projection.go).
type Installed struct {
	Space    string                     `json:"space"`
	Status   *string                    `json:"status"`
	Dir      *string                    `json:"dir"`
	ID       *string                    `json:"id"`
	Sections map[string]json.RawMessage `json:"sections"`
}

// Discover lists the installed spaces with an id (`wsm ls --json`: a tool reads another's list
// with --json, never its files) and loads each one from its row and the bus: its anfsd block
// (sections), agm's projection of its agm block (look, on host: projection.go), their relative
// paths from its dir, its anfsd.approvals as the spaces above it merge them (`wsm policy ls
// --json`, policies.go). wsm is the program (wsm on PATH by default).
func Discover(ctx context.Context, wsm string, env Env, look Lookup, host string) ([]*Space, error) {
	if wsm == "" {
		wsm = "wsm"
	}
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, wsm, "ls", "--json")
	cmd.Env = append(cmd.Environ(), "ANFS_EVENT_LOG=off")
	out, err := cmd.Output()
	if err != nil {
		msg := err.Error()
		if ee, ok := err.(*exec.ExitError); ok && len(ee.Stderr) > 0 {
			msg = strings.TrimSpace(string(ee.Stderr))
		}
		return nil, fmt.Errorf("wsm ls --json: %s", msg)
	}
	var rows []Installed
	if err := json.Unmarshal(out, &rows); err != nil {
		return nil, fmt.Errorf("wsm ls --json: %v", err)
	}
	var spaces []*Space
	for _, r := range rows {
		if r.Dir == nil || r.ID == nil || *r.ID == "" {
			continue
		}
		if r.Status != nil && (*r.Status == "invalid" || *r.Status == "not in the source") {
			continue
		}
		agm, why := agmBlock(look, host, *r.ID)
		spaces = append(spaces, FromRow(r, env, agm, why))
	}
	// anfsd.approvals down the spaces, tightened only (policies.go)
	pol, perr := ReadPolicies(ctx, wsm)
	ApplyPolicies(spaces, pol, perr)
	return spaces, nil
}

// FromRow is the space a wsm ls --json row says (its id, dir and anfsd's block) with agm's block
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
