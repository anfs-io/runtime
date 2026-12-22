package land

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// States of an approval: requested, then given (then done or failed), refused or expired.
const (
	Requested = "requested"
	Given     = "given"
	Done      = "done"
	Failed    = "failed"
	Refused   = "refused"
	Expired   = "expired"
)

// Pending says whether an approval waits for an answer.
func Pending(state string) bool { return state == Requested }

// Repo is one repository of a merge (or a push): where it lands and the exact objects.
type Repo struct {
	Name    string `json:"name"`
	Origin  string `json:"origin"`           // the clone the job's worktree is of (the live one)
	Main    string `json:"main"`             // its main branch
	Base    string `json:"base"`             // main's sha when requested
	Head    string `json:"head"`             // the job branch's tip: what is approved
	Commits int    `json:"commits"`          // base..head
	Files   int    `json:"files"`            // changed, base...head
	Source  string `json:"source,omitempty"` // the source's id (<org>/<label>), when the origin is a source's checkout
	Remote  string `json:"remote,omitempty"` // push: the remote and branch
	Result  string `json:"result,omitempty"` // done: base..head as merged
}

// Verify is the check anfsd ran in the job before the request.
type Verify struct {
	Argv []string `json:"argv"`
	Exit int      `json:"exit"`
	Log  string   `json:"log"` // its output (verify.log in the record)
}

// Answer is answer.json: written by the inbox path only (anfsd inbox answer, exclusively),
// never from an event. The actor is the one that path resolved outside any run.
type Answer struct {
	Verb       string `json:"verb"` // approve, refuse (dismiss: an unhandled item's)
	Actor      string `json:"actor"`
	ActorSpace string `json:"actorspace,omitempty"`
	ActorRole  string `json:"actorrole,omitempty"`
	Via        string `json:"via"` // cli, ui; auto is anfsd's own, never in a file
	Reason     string `json:"reason,omitempty"`
	Through    string `json:"through,omitempty"` // the later steps of the run given now (install, push)
	Terminal   bool   `json:"terminal,omitempty"`
	At         string `json:"at"`
	Pid        int    `json:"pid,omitempty"`
	// From: given by the --through of approval From (the record of a later step)
	From string `json:"from,omitempty"`
}

// Approval is approval.json: the request, what it is for, the exact commands, and how it went.
type Approval struct {
	ID      string `json:"id"`
	Step    string `json:"step"` // merge, install, push, policy
	State   string `json:"state"`
	Space   string `json:"space"`    // the space's path ("machine" for a request with none)
	SpaceID string `json:"space_id"` // the scope of its events
	To      string `json:"to"`       // person (later: a role address)
	// Policy is who answers: person, auto, person (forced: space.yml changed), person (a request)
	Policy string `json:"policy"`
	// Terminal: answered only by a person at a terminal (policy, a push under push: person)
	Terminal bool `json:"terminal"`

	Run         string `json:"run,omitempty"`
	Rule        string `json:"rule,omitempty"`
	Job         string `json:"job,omitempty"`
	JobDir      string `json:"job_dir,omitempty"`
	Trigger     string `json:"trigger,omitempty"` // the event that started the run
	TriggerType string `json:"trigger_type,omitempty"`
	Report      string `json:"report,omitempty"` // its subject, when it is a report.*

	Repos    []Repo   `json:"repos,omitempty"`
	Packages []string `json:"packages,omitempty"` // install: <source>/<name>
	ByHand   []string `json:"by_hand,omitempty"`  // what a merge changed that anfsd does not install
	// SpaceYML: each space.yml the merge changes, with the top-level keys that change
	SpaceYML []string `json:"space_yml,omitempty"`
	Was      string   `json:"was,omitempty"` // policy: the one in force
	Now      string   `json:"now,omitempty"` // policy: the file's
	FileSha  string   `json:"file_sha,omitempty"`
	File     string   `json:"file,omitempty"`

	// Commands are exactly what approve runs, in order (no shell); Close the report close after
	// them (in this step: after install, or after merge when install is skipped or not landed)
	Commands [][]string `json:"commands"`
	Close    []string   `json:"close,omitempty"`
	Next     []string   `json:"next,omitempty"` // the run's steps after this one
	Then     []string   `json:"then,omitempty"` // what they would run, as known now
	Verify   *Verify    `json:"verify,omitempty"`

	RequestedBy string  `json:"requested_by,omitempty"` // anfs inbox request: who asked
	Requested   string  `json:"requested"`
	Answered    string  `json:"answered,omitempty"`
	Ended       string  `json:"ended,omitempty"`
	Answer      *Answer `json:"answer,omitempty"`
	Reason      string  `json:"reason,omitempty"` // refused, expired, failed
	Detail      string  `json:"detail,omitempty"`
	Result      string  `json:"result,omitempty"` // done
	Event       string  `json:"event,omitempty"`  // the approval.requested event's id

	// What the answer led to, for anfs inbox approve|refuse to report (agents/04 feedback):
	// Closed the report close's outcome ("closed r-1", or what failed); NextID the approval
	// requested after this one (the run's next step); Skipped the run's steps skipped after it;
	// Settled when anfsd finished acting on the answer (this step, and the next step requested
	// or the run ended), written last
	Closed  string   `json:"closed,omitempty"`
	NextID  string   `json:"next_id,omitempty"`
	Skipped []string `json:"skipped,omitempty"`
	Settled string   `json:"settled,omitempty"`
}

// Last8 is the id's last 8 characters (what anfs inbox shows and takes).
func (a *Approval) Last8() string { return a.ID[len(a.ID)-8:] }

// Store is ~/.local/state/anfsd/approvals: a directory per approval, like run records. OnSave,
// when set, is called after each save (the inbox summary's Poke).
type Store struct {
	Dir    string
	OnSave func()
}

// ApprovalDir is one approval's directory.
func (s Store) ApprovalDir(id string) string { return filepath.Join(s.Dir, id) }

// Save writes approval.json (temp file, rename).
func (s Store) Save(a *Approval) error {
	b, err := json.MarshalIndent(a, "", "  ")
	if err != nil {
		return err
	}
	err = writeAtomic(filepath.Join(s.ApprovalDir(a.ID), "approval.json"), append(b, '\n'))
	if err == nil && s.OnSave != nil {
		s.OnSave()
	}
	return err
}

// Load reads one approval.
func (s Store) Load(id string) (*Approval, error) {
	b, err := os.ReadFile(filepath.Join(s.ApprovalDir(id), "approval.json"))
	if err != nil {
		return nil, err
	}
	var a Approval
	if err := json.Unmarshal(b, &a); err != nil {
		return nil, fmt.Errorf("%s/approval.json: %v", id, err)
	}
	return &a, nil
}

// All reads every approval, oldest first (UUIDv7 ids sort by time).
func (s Store) All() ([]*Approval, error) {
	ents, err := os.ReadDir(s.Dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []*Approval
	for _, e := range ents {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		if a, err := s.Load(e.Name()); err == nil {
			out = append(out, a)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// Find is the approval whose id is q or ends with it (8 characters at least).
func (s Store) Find(q string) (*Approval, error) {
	if len(q) < 8 {
		return nil, fmt.Errorf("%q: an approval's id or its last 8 characters", q)
	}
	all, err := s.All()
	if err != nil {
		return nil, err
	}
	var found []*Approval
	for _, a := range all {
		if a.ID == q || strings.HasSuffix(a.ID, q) {
			found = append(found, a)
		}
	}
	switch len(found) {
	case 0:
		return nil, os.ErrNotExist
	case 1:
		return found[0], nil
	}
	return nil, fmt.Errorf("%s names %d approvals: give more of the id", q, len(found))
}

// AnswerFile is an approval's answer.json.
func (s Store) AnswerFile(id string) string { return filepath.Join(s.ApprovalDir(id), "answer.json") }

// ReadAnswer reads an answer.json (an approval's, or an unhandled run's dismiss.json).
func ReadAnswer(path string) (*Answer, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var a Answer
	if err := json.Unmarshal(b, &a); err != nil {
		return nil, fmt.Errorf("%s: %v", path, err)
	}
	return &a, nil
}

// WriteAnswer makes path exclusively (O_EXCL): a second answer finds it and is refused.
func WriteAnswer(path string, a *Answer) error {
	b, err := json.Marshal(a)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		f.Close()
		os.Remove(path)
		return err
	}
	return f.Close()
}

func writeAtomic(path string, b []byte) error {
	d := filepath.Dir(path)
	if err := os.MkdirAll(d, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(d, "."+filepath.Base(path)+".")
	if err != nil {
		return err
	}
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	return os.Rename(tmp.Name(), path)
}

func now() string { return time.Now().UTC().Format("2006-01-02T15:04:05.000Z") }
