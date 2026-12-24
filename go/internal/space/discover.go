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
// space's file but wsm's own, by its package's name (anfs-98gdy): anfsd reads its own and agm's.
type Installed struct {
	Space    string                     `json:"space"`
	Status   *string                    `json:"status"`
	Dir      *string                    `json:"dir"`
	ID       *string                    `json:"id"`
	Sections map[string]json.RawMessage `json:"sections"`
}

// Discover lists the installed spaces with an id (`wsm ls --json`: a tool reads another's list
// with --json, never its files) and loads each one from its row: its anfsd and agm blocks
// (sections), their relative paths from its dir, its anfsd.approvals as the spaces above it merge
// them (`wsm policy ls --json`, policies.go). wsm is the program (wsm on PATH by default).
func Discover(ctx context.Context, wsm string, env Env) ([]*Space, error) {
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
		spaces = append(spaces, FromRow(r, env))
	}
	// anfsd.approvals down the spaces, tightened only (policies.go)
	pol, perr := ReadPolicies(ctx, wsm)
	ApplyPolicies(spaces, pol, perr)
	return spaces, nil
}

// FromRow is the space a wsm ls --json row says (its id, dir and the blocks anfsd reads), parsed as
// the file would be: {id, anfsd: sections.anfsd, agm: sections.agm} (JSON is YAML). File is the
// space's space.yml, for display and the policy's sha (internal/land).
func FromRow(r Installed, env Env) *Space {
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
	for _, k := range []string{BlockAnfsd, BlockAgm} {
		if v, ok := r.Sections[k]; ok {
			doc[k] = v
		}
	}
	b, _ := json.Marshal(doc)
	s := &Space{Path: r.Space, Dir: dir, File: filepath.Join(dir, "space.yml"), Roles: map[string]*Role{}, Approvals: DefaultApprovals()}
	return parse(s, b, env)
}

// Rules is every rule of the spaces, in order.
func Rules(spaces []*Space) []*Rule {
	var out []*Rule
	for _, s := range spaces {
		out = append(out, s.Rules...)
	}
	return out
}
