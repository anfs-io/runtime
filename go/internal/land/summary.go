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

// The inbox's summary (agents/06b): what waits on the person per space, cheap to read on every
// prompt of a Claude session (the claude hook reads agm's copy of it, without jq, so the line's
// layout is fixed: compact JSON, the keys in this order). A projection of the records
// (approvals/, runs/): anfsd publishes it with the rest of its state as summary.<host> in its own
// KV bucket (state.go), and agm's watch keeps it in agm's state as it changes (anfs-1e99h Q7 b).
//
//	{"v":1,"total":3,"spaces":{"<space id>":{"space":"anfs","approvals":2,"unhandled":0,
//	  "oldest":"<UTC>","items":["merge kernel +3 (r-20261024-2)","install anfs/pcm"]},...}}
//
// items are the first two pending, oldest first, as "<step> <what>" (agm message ls's STEP and
// WHAT; unhandled work's step is dispatch). A space with nothing pending is left out; a request
// with no space is under "machine". Published (only the keys that changed) a moment after any
// record is saved (Poke, from both stores' OnSave) and after each Process; again every
// RetryEvery while the bus refuses it.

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

// Summary keeps anfsd's state on the bus in step with the records (state.go).
type Summary struct {
	// KV is anfsd's own bucket; nil: nothing is published (anfsd match, tests of the summary alone)
	KV        Publisher
	Host      string
	Approvals Store
	Runs      supervise.Store
	Logf      func(string, ...any)
	// Delay gathers the saves of one change into one write (500 ms)
	Delay time.Duration
	// RetryEvery is how soon a publish the bus refused is tried again (15 s)
	RetryEvery time.Duration
	// Now is the clock (time.Now)
	Now func() time.Time

	mu   sync.Mutex
	poke chan struct{}

	// pub guards what is published (held while the bus is asked: never by Poke)
	pub       sync.Mutex
	published map[string][]byte // what the bucket holds of ours, as last put (nil: not read yet)
	failed    bool
	saidFail  bool
}

// RetryEveryDefault is RetryEvery's default.
const RetryEveryDefault = 15 * time.Second

// Start writes the summary now, then again after each Poke until ctx is done.
func (s *Summary) Start(ctx context.Context) {
	s.mu.Lock()
	if s.poke == nil {
		s.poke = make(chan struct{}, 1)
	}
	poke := s.poke
	s.mu.Unlock()
	s.write(ctx)
	delay := s.Delay
	if delay <= 0 {
		delay = 500 * time.Millisecond
	}
	retry := s.RetryEvery
	if retry <= 0 {
		retry = RetryEveryDefault
	}
	go func() {
		t := time.NewTicker(retry)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-poke:
			case <-t.C:
				s.pub.Lock()
				again := s.failed
				s.pub.Unlock()
				if !again {
					continue
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(delay):
			}
			s.write(ctx)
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

// Write computes the summary and the rest of anfsd's state from the records and publishes what
// changed.
func (s *Summary) Write() error { return s.write(context.Background()) }

func (s *Summary) write(ctx context.Context) error {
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
	if s.KV == nil {
		return nil
	}
	now := time.Now()
	if s.Now != nil {
		now = s.Now()
	}
	want := stateValues(s.Host, b, approvals, s.Approvals, runs, s.Runs, now)
	s.pub.Lock()
	defer s.pub.Unlock()
	pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if s.published == nil {
		// what an earlier anfsd left: each of this host's keys, to be put again or removed
		pub := map[string][]byte{}
		for _, f := range []string{RunKeyPrefix + s.Host + ".>", ApprovalKeyPrefix + s.Host + ".>"} {
			ks, err := s.KV.Keys(pctx, f)
			if err != nil {
				return s.failPublish(err)
			}
			for _, k := range ks {
				pub[k] = nil
			}
		}
		s.published = pub
	}
	var first error
	for k, v := range want {
		if old, ok := s.published[k]; ok && old != nil && bytes.Equal(old, v) {
			continue
		}
		if err := s.KV.Put(pctx, k, v); err != nil {
			if first == nil {
				first = err
			}
			continue
		}
		s.published[k] = v
	}
	for k := range s.published {
		if _, ok := want[k]; ok {
			continue
		}
		if err := s.KV.Delete(pctx, k); err != nil {
			if first == nil {
				first = err
			}
			continue
		}
		delete(s.published, k)
	}
	if first != nil {
		return s.failPublish(first)
	}
	if s.failed && s.Logf != nil {
		s.Logf("state: on the bus again")
	}
	s.failed, s.saidFail = false, false
	return nil
}

// failPublish: the bus refused (s.pub held); said once until it takes them again
func (s *Summary) failPublish(err error) error {
	s.failed = true
	if !s.saidFail && s.Logf != nil {
		every := s.RetryEvery
		if every <= 0 {
			every = RetryEveryDefault
		}
		s.Logf("state: not on the bus: %v (again every %s)", err, every)
	}
	s.saidFail = true
	return err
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
// give them): pending approvals, and unhandled work as agm message ls finds it.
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
		return "machine"
	}
	return sid
}

// approvalWhat is agm message ls's WHAT for an approval
func approvalWhat(a *Approval) string {
	switch a.Step {
	case space.StepMerge:
		var rs []string
		for _, r := range a.Repos {
			rs = append(rs, r.Name+" +"+strconv.Itoa(r.Commits))
		}
		return strings.Join(rs, ", ")
	case space.StepInstall:
		return strings.Join(a.Packages, ", ")
	case space.StepPush:
		var rs []string
		for _, r := range a.Repos {
			rs = append(rs, r.Name+": "+r.Remote)
		}
		return strings.Join(rs, ", ")
	case space.StepPolicy:
		return "anfsd.approvals: " + a.Now
	}
	return "-"
}

// unhandled is agm message ls's unhandled work (the kernel's anfsd library, anfsd_unhandled): per space, rule
// and event the newest record, when it is unhandled (rejected for stale, loop, queue or rate,
// still held, or an outcome in the inbox: Record.Unhandled) and nobody dismissed it
func unhandled(runs []*supervise.Record, rs supervise.Store) []pending {
	newest := map[string]*supervise.Record{}
	var keys []string
	for _, r := range runs {
		if r.Event == "" {
			continue
		}
		k := r.SpaceID + "/" + r.Route + "|" + r.Event
		if _, ok := newest[k]; !ok {
			keys = append(keys, k)
		}
		newest[k] = r
	}
	var out []pending
	for _, k := range keys {
		r := newest[k]
		what, ok := r.Unhandled()
		if !ok {
			continue
		}
		if exists(DismissedFile(rs, r.ID)) {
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
			item: "dispatch " + r.EventType + subj + " for " + r.Route + " " + what})
	}
	return out
}

func exists(p string) bool { _, err := os.Stat(p); return err == nil }
