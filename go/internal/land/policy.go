package land

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/anfs-io/runtime/go/internal/space"
)

// The effective policy is not a space's file: it is the one the person last accepted, kept in
// <PolicyDir>/<space id>.json. A space first seen gets all person. At each rule load the file's
// anfsd.approvals (down the spaces: internal/space's policies.go) is compared with it: equal, nothing;
// a tightening (no step from person to auto: a parent's auto to person, inherited or the space's
// own, an invalid anfsd.approvals read as all person), in force at once, by anfsd, a request for an
// earlier change superseded (a policy only tightened needs no consent: anfs-30w1u); a loosening,
// the accepted one stays in force and a policy approval is requested (was, now) once per distinct
// content, a newer change superseding it. A policy approval is always the person's and answered
// only at a terminal.

// Policy is a policy file.
type Policy struct {
	Space     string `json:"space"`
	SpaceID   string `json:"space_id"`
	Approvals string `json:"approvals"` // merge=person,install=person,push=person
	By        string `json:"by"`
	At        string `json:"at"`
	File      string `json:"file,omitempty"`
	Sha       string `json:"sha,omitempty"` // the space.yml's sha256 when accepted
	Approval  string `json:"approval,omitempty"`
}

func (l *Lander) policyFile(spaceID string) string {
	return filepath.Join(l.PolicyDir, spaceID+".json")
}

// ReadPolicy is a space's policy in force; false when it has none yet.
func (l *Lander) ReadPolicy(spaceID string) (*Policy, bool) {
	b, err := os.ReadFile(l.policyFile(spaceID))
	if err != nil {
		return nil, false
	}
	var p Policy
	if json.Unmarshal(b, &p) != nil {
		return nil, false
	}
	return &p, true
}

// Accepted is the policy in force for a space: all person when it has none (or it cannot be read).
func (l *Lander) Accepted(spaceID string) space.Approvals {
	if p, ok := l.ReadPolicy(spaceID); ok {
		if a, err := space.ParseApprovals(p.Approvals); err == nil {
			return a
		}
	}
	return space.DefaultApprovals()
}

func (l *Lander) writePolicy(p *Policy) error {
	b, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomic(l.policyFile(p.SpaceID), append(b, '\n'))
}

func fileSha(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// Spaces compares each space's anfsd.approvals with the policy in force, after each rule load
// (dispatch.Dispatcher.Loaded); then the lander looks at what waits.
func (l *Lander) Spaces(spaces []*space.Space) {
	l.mu.Lock()
	all, _ := l.Store.All()
	for _, s := range spaces {
		if s.ID == "" || s.Err != nil {
			continue
		}
		l.comparePolicy(s, all)
	}
	l.mu.Unlock()
	l.Wake()
}

func (l *Lander) comparePolicy(s *space.Space, all []*Approval) {
	p, ok := l.ReadPolicy(s.ID)
	if !ok {
		p = &Policy{Space: s.Path, SpaceID: s.ID, Approvals: space.DefaultApprovals().String(), By: actorAnfsd + " (first sight: all person)",
			At: now(), File: s.File, Sha: fileSha(s.File)}
		if err := l.writePolicy(p); err != nil {
			l.logf("policy of %s: %v", s.Path, err)
			return
		}
		l.logf("policy of %s: first seen, %s", s.Path, p.Approvals)
	}
	file := s.Approvals.String()
	var pending, latest *Approval
	for _, a := range all {
		if a.Step != space.StepPolicy || a.SpaceID != s.ID {
			continue
		}
		if a.State != Expired {
			latest = a
		}
		if a.State == Requested {
			pending = a
		}
	}
	if file == p.Approvals {
		if pending != nil {
			l.expire(pending, "superseded", "the file says what is in force again")
		}
		return
	}
	if inForce, _ := space.ParseApprovals(p.Approvals); s.Approvals.Tightens(inForce) {
		if pending != nil {
			l.expire(pending, "superseded", "a tightening, in force without asking: "+file)
		}
		was := p.Approvals
		p = &Policy{Space: s.Path, SpaceID: s.ID, Approvals: file, By: actorAnfsd + " (a tightening: no consent needed)",
			At: now(), File: s.File, Sha: fileSha(s.File)}
		if err := l.writePolicy(p); err != nil {
			l.logf("policy of %s: %v", s.Path, err)
			return
		}
		l.logf("policy of %s: tightened, in force without asking: %s (was %s)", s.Path, file, was)
		return
	}
	if pending != nil && pending.Now == file {
		return
	}
	if latest != nil && latest.Now == file && latest.State == Refused {
		return // refused once: not asked again for the same content
	}
	if pending != nil {
		l.expire(pending, "superseded", "a newer change: "+file)
	}
	a := &Approval{ID: newID(), Step: space.StepPolicy, Space: s.Path, SpaceID: s.ID, Was: p.Approvals, Now: file,
		File: s.File, FileSha: fileSha(s.File), Policy: space.PolicyPerson + " (always: a policy change)", Terminal: true,
		Commands: [][]string{}}
	if s.ApprovalsErr != nil {
		a.Detail = "the file's anfsd.approvals is invalid (" + s.ApprovalsErr.Error() + "): read as all person"
	}
	if err := l.request(a); err != nil {
		l.logf("policy of %s: not requested: %v", s.Path, err)
	}
}

// acceptPolicy: a given policy approval puts its values in force
func (l *Lander) acceptPolicy(a *Approval) (string, error) {
	if _, err := space.ParseApprovals(a.Now); err != nil {
		return "", err
	}
	if a.Answer == nil {
		return "", errors.New("no answer")
	}
	p := &Policy{Space: a.Space, SpaceID: a.SpaceID, Approvals: a.Now, By: a.Answer.Actor, At: now(), File: a.File, Sha: a.FileSha, Approval: a.ID}
	if err := l.writePolicy(p); err != nil {
		return "", err
	}
	return "in force: " + a.Now, nil
}
