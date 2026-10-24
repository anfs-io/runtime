package land

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/anfs-io/runtime/go/internal/supervise"
)

// The inbox's summary (agents/06b): ~/.local/state/anfsd/inbox/summary.json, what waits on the
// person per space, cheap to read on every prompt of a Claude session (core's claude hook reads
// this one file, without jq, so the line's layout is fixed: compact JSON, the keys in this
// order). A projection: the records (approvals/, runs/) stay the inbox; anfs inbox reads those.
//
//	{"v":1,"total":3,"spaces":{"<space id>":{"space":"anfs-dev","approvals":2,"unhandled":0,
//	  "oldest":"<UTC>","items":["merge core +3 (r-20261024-2)","install core/pcm"]},...}}
//
// items are the first two pending, oldest first, as "<step> <what>" (anfs inbox ls's STEP and
// WHAT; unhandled work's step is dispatch). A space with nothing pending is left out; a request
// with no space is under "host". Rewritten (temp file, rename) only when it changes, a moment
// after any record is saved (Poke, from both stores' OnSave) and after each Process.

// SummaryItems is how many items a space's entry names.
const SummaryItems = 2

// SpaceSummary is one space's entry.
type SpaceSummary struct {
	Space     string   `json:"space"`
	Approvals int      `json:"approvals"`
	Unhandled int      `json:"unhandled"`
	Oldest    string   `json:"oldest"`
	Items     []string `json:"items"`
}

// SummaryFile is summary.json.
type SummaryFile struct {
	V      int                      `json:"v"`
	Total  int                      `json:"total"`
	Spaces map[string]*SpaceSummary `json:"spaces"`
}

// Summary keeps summary.json in step with the records.
type Summary struct {
	Path      string
	Approvals Store
	Runs      supervise.Store
	Logf      func(string, ...any)
	// Delay gathers the saves of one change into one write (500 ms)
	Delay time.Duration

	mu   sync.Mutex
	poke chan struct{}
	last []byte
}

// Start writes the summary now, then again after each Poke until ctx is done.
func (s *Summary) Start(ctx context.Context) {
	s.mu.Lock()
	if s.poke == nil {
		s.poke = make(chan struct{}, 1)
	}
	poke := s.poke
	s.mu.Unlock()
	s.Write()
	delay := s.Delay
	if delay <= 0 {
		delay = 500 * time.Millisecond
	}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-poke:
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(delay):
			}
			s.Write()
		}
	}()
}

// Poke has the summary written again soon; never blocks. Safe on a nil Summary.
func (s *Summary) Poke() {
	if s == nil {
		return
	}
	s.mu.Lock()
	p := s.poke
	s.mu.Unlock()
	if p == nil {
		return
	}
	select {
	case p <- struct{}{}:
	default:
	}
}

// Write computes the summary from the records and writes it when it changed.
func (s *Summary) Write() error {
	approvals, err := s.Approvals.All()
	if err != nil {
		return s.fail(err)
	}
	runs, err := s.Runs.All()
	if err != nil {
		return s.fail(err)
	}
	b, err := json.Marshal(ComputeSummary(approvals, runs, s.Runs))
	if err != nil {
		return s.fail(err)
	}
	b = append(b, '\n')
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.last == nil {
		if cur, err := os.ReadFile(s.Path); err == nil {
			s.last = cur
		}
	}
	if bytes.Equal(b, s.last) {
		return nil
	}
	if err := writeAtomic(s.Path, b); err != nil {
		return s.fail(err)
	}
	s.last = b
	return nil
}

func (s *Summary) fail(err error) error {
	if s.Logf != nil {
		s.Logf("inbox summary: %v", err)
	}
	return err
}

type pending struct {
	sid, space, at, item string
	approval             bool
}

// ComputeSummary is the summary of these records (approvals and runs oldest first, as the stores
// give them): pending approvals, and unhandled work as anfs inbox ls finds it.
func ComputeSummary(approvals []*Approval, runs []*supervise.Record, rs supervise.Store) *SummaryFile {
	var all []pending
	for _, a := range approvals {
		if !Pending(a.State) {
			continue
		}
		all = append(all, pending{sid: scopeOf(a.SpaceID), space: a.Space, at: a.Requested, item: a.Step + " " + approvalWhat(a), approval: true})
	}
	all = append(all, unhandled(runs, rs)...)
	sort.SliceStable(all, func(i, j int) bool { return all[i].at < all[j].at })
	f := &SummaryFile{V: 1, Spaces: map[string]*SpaceSummary{}}
	for _, p := range all {
		e := f.Spaces[p.sid]
		if e == nil {
			e = &SpaceSummary{Space: p.space, Oldest: p.at, Items: []string{}}
			f.Spaces[p.sid] = e
		}
		if p.approval {
			e.Approvals++
		} else {
			e.Unhandled++
		}
		if len(e.Items) < SummaryItems {
			e.Items = append(e.Items, p.item)
		}
		f.Total++
	}
	return f
}

func scopeOf(sid string) string {
	if sid == "" {
		return "host"
	}
	return sid
}

// approvalWhat is anfs inbox ls's WHAT for an approval
func approvalWhat(a *Approval) string {
	switch a.Step {
	case space.StepMerge:
		var rs []string
		for _, r := range a.Repos {
			rs = append(rs, r.Name+" +"+strconv.Itoa(r.Commits))
		}
		w := strings.Join(rs, ", ")
		if a.Report != "" {
			w += " (" + a.Report + ")"
		}
		return w
	case space.StepInstall:
		return strings.Join(a.Packages, ", ")
	case space.StepPush:
		var rs []string
		for _, r := range a.Repos {
			rs = append(rs, r.Name+": "+r.Remote)
		}
		return strings.Join(rs, ", ")
	case space.StepPolicy:
		return "approvals: " + a.Now
	}
	return "-"
}

// unhandled is anfs inbox ls's unhandled work (core's anfs-inbox, _ib_unhandled): per space, rule
// and event the newest record, when it was rejected for stale, loop, queue or rate, or is still
// held, and nobody dismissed it
func unhandled(runs []*supervise.Record, rs supervise.Store) []pending {
	newest := map[string]*supervise.Record{}
	var keys []string
	for _, r := range runs {
		if r.Event == "" {
			continue
		}
		k := r.SpaceID + "/" + r.Rule + "|" + r.Event
		if _, ok := newest[k]; !ok {
			keys = append(keys, k)
		}
		newest[k] = r
	}
	var out []pending
	for _, k := range keys {
		r := newest[k]
		var what string
		switch {
		case r.State == supervise.Rejected && (r.Reason == "stale" || r.Reason == "loop" || r.Reason == "queue" || r.Reason == "rate"):
			what = "(" + r.Reason + ")"
		case r.State == supervise.Submitted && r.Held != "":
			what = "(held: " + r.Held + ")"
		default:
			continue
		}
		if exists(DismissFile(rs, r.ID)) || exists(rs.RunDir(r.ID)+"/dismissed.json") {
			continue
		}
		subj := ""
		if r.Subject != "" {
			subj = " " + r.Subject
		}
		at := r.Ended
		if at == "" {
			at = r.Submitted
		}
		out = append(out, pending{sid: scopeOf(r.SpaceID), space: r.Space, at: at,
			item: "dispatch " + r.EventType + subj + " for " + r.Rule + " " + what})
	}
	return out
}

func exists(p string) bool { _, err := os.Stat(p); return err == nil }
