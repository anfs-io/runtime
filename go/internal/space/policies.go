package space

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

// Policies (anfs-30w1u): anfsd.approvals is a policy (the kernel's lib/anfs/policies): a subspace
// inherits each step from the spaces above it, up to the root space, and may tighten it (auto to
// person), never loosen it. The spaces' layers are merged in one place, the kernel's
// lib/anfs/layers.sh, which `wsm policy ls --json` runs: anfsd reads the steps in force from it and
// keeps no cascade of its own.

// PolicyRow is a row of `wsm policy ls --json`, as far as anfsd needs it: the policy's field (its
// path in space.yml, without its leading dot: anfsd.approvals.merge), the value in force ("" when no space states it: anfsd's
// default, person), the space that states it, and the space's own (declared; one that differs from
// the value is looser, not applied).
type PolicyRow struct {
	Space    string `json:"space"`
	ID       string `json:"id"`
	Field    string `json:"field"`
	Value    string `json:"value"`
	From     string `json:"from"`
	Declared string `json:"declared"`
}

// PolicyField is the start of an approvals step's field in wsm policy ls --json (the kernel's
// lib/anfs/policies: .anfsd.approvals.<step>, the field without its leading dot)
const PolicyField = "anfsd.approvals."

// ReadPolicies runs `wsm policy ls --json` (wsm the program, "wsm" by default).
func ReadPolicies(ctx context.Context, wsm string) ([]PolicyRow, error) {
	if wsm == "" {
		wsm = "wsm"
	}
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, wsm, "policy", "ls", "--json")
	cmd.Env = append(cmd.Environ(), "ANFS_EVENT_LOG=off")
	out, err := cmd.Output()
	if err != nil {
		msg := err.Error()
		if ee, ok := err.(*exec.ExitError); ok && len(ee.Stderr) > 0 {
			msg = strings.TrimSpace(string(ee.Stderr))
		}
		return nil, fmt.Errorf("wsm policy ls --json: %s", msg)
	}
	var rows []PolicyRow
	if err := json.Unmarshal(out, &rows); err != nil {
		return nil, fmt.Errorf("wsm policy ls --json: %v", err)
	}
	return rows, nil
}

// ApplyPolicies sets each space's Approvals to the steps in force down the spaces (rows, from
// ReadPolicies; err its failure). A step the rows name for the space is theirs: a value no space
// states is person, a looser one the space declares is a warning (the stricter stands). A step
// they do not name is not a policy there, and stays the space's own. A space whose own anfsd.approvals
// is invalid stays all person (ApprovalsErr). When wsm could not say (err), each space's own is
// read, with a warning.
func ApplyPolicies(spaces []*Space, rows []PolicyRow, err error) {
	bySpace := map[string]map[string]PolicyRow{}
	for _, r := range rows {
		step, ok := strings.CutPrefix(r.Field, PolicyField)
		if !ok || !isStep(step) {
			continue
		}
		if bySpace[r.Space] == nil {
			bySpace[r.Space] = map[string]PolicyRow{}
		}
		bySpace[r.Space][step] = r
	}
	for _, s := range spaces {
		if s.Err != nil || s.ApprovalsErr != nil {
			continue
		}
		if err != nil {
			s.Warnings = append(s.Warnings, "anfsd.approvals: the spaces above it not read ("+err.Error()+"): its own is read")
			continue
		}
		steps := bySpace[s.Path]
		a := Approvals{}
		for _, st := range Steps {
			a[st] = s.Approvals[st]
			r, ok := steps[st]
			if !ok {
				continue
			}
			switch r.Value {
			case PolicyAuto, PolicyPerson:
				a[st] = r.Value
			default:
				a[st] = PolicyPerson
			}
			if r.Declared != "" && r.Declared != r.Value && r.From != s.Path {
				s.Warnings = append(s.Warnings, fmt.Sprintf("anfsd.approvals.%s: %s is looser than %s's %s: not applied, %s stands (a policy is tightened only; wsm policy ls)",
					st, r.Declared, r.From, a[st], a[st]))
			}
		}
		s.Approvals = a
	}
}
