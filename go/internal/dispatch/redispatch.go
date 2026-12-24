package dispatch

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/space"
)

// Request is one agm session create --event request: <state>/anfsd/redispatch/<uuid>.json.
type Request struct {
	Event string `json:"event"` // the event's line, as in the log
	Route string `json:"route"` // one rule's name, or "" for every rule that matches
	By    string `json:"by"`    // who asked (their actor)
	Again bool   `json:"again"` // also when the rule already handled the event (a failed run's second try)
	// Note is appended to the run's prompt (agm message answer <id> redispatch --note; anfsd's own after a
	// failed verify:, the check's output)
	Note string `json:"note,omitempty"`
}

// Redispatch handles every request in RedispatchDir, oldest first, and removes it: for each rule
// that matches (or the one named), a run is submitted that skips stale, rate and loop (the person
// asked for it); it may still be held for its space's queue. Refused, and logged: a rule that is
// disabled or invalid, one that already has a run not ended, and one that handled the event
// unless again is set; a run of the event held for the rate is released instead (04). Returns what
// it did, one line per rule.
func (d *Dispatcher) Redispatch() []string {
	if d.RedispatchDir == "" {
		return nil
	}
	ents, err := os.ReadDir(d.RedispatchDir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			d.logf("redispatch: %v", err)
		}
		return nil
	}
	var names []string
	for _, e := range ents {
		if e.Type().IsRegular() && strings.HasSuffix(e.Name(), ".json") && !strings.HasPrefix(e.Name(), ".") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	var out []string
	for _, n := range names {
		p := filepath.Join(d.RedispatchDir, n)
		for _, l := range d.redispatchFile(p) {
			d.logf("redispatch %s: %s", strings.TrimSuffix(n, ".json"), l)
			out = append(out, l)
		}
		if err := os.Remove(p); err != nil {
			d.logf("redispatch: removing %s: %v", n, err)
		}
	}
	return out
}

func (d *Dispatcher) redispatchFile(p string) []string {
	b, err := os.ReadFile(p)
	if err != nil {
		return []string{"not read: " + err.Error()}
	}
	var q Request
	if err := json.Unmarshal(b, &q); err != nil {
		return []string{"not a request: " + err.Error()}
	}
	out, _ := d.redispatch(q)
	return out
}

// RedispatchNow is one request handled at once (anfsd's own: the supervisor's automatic
// redispatch after a failed verify:): the run submitted, or why not.
func (d *Dispatcher) RedispatchNow(q Request) (string, error) {
	out, ids := d.redispatch(q)
	for _, l := range out {
		d.logf("redispatch by %s: %s", q.By, l)
	}
	if len(ids) == 0 {
		return "", errors.New(strings.Join(out, "; "))
	}
	return ids[0], nil
}

// redispatch: what it did per rule, and the runs it submitted
func (d *Dispatcher) redispatch(q Request) ([]string, []string) {
	line := []byte(strings.TrimSpace(q.Event))
	ev, err := cloudevent.Parse(line)
	if err != nil {
		return []string{"not an event: " + err.Error()}, nil
	}
	if q.By == "" {
		q.By = "unknown"
	}
	d.mu.Lock()
	spaces := d.spaces
	d.mu.Unlock()
	var out, ids []string
	named := false
	for _, s := range spaces {
		for _, r := range s.Routes {
			if q.Route != "" && r.Name != q.Route {
				continue
			}
			named = true
			if r.Status == space.StatusInvalid {
				if q.Route != "" {
					out = append(out, fmt.Sprintf("%s/%s: refused: invalid (%s)", s.Path, r.Name, r.Reason))
				}
				continue
			}
			if !r.Matches(ev, d.SpacePath(ev.Scope)) {
				if q.Route != "" {
					out = append(out, fmt.Sprintf("%s/%s: does not match: %s", s.Path, r.Name, whyNot(r, ev, d.SpacePath(ev.Scope))))
				}
				continue
			}
			said, id := d.redispatchRoute(r, ev, line, q)
			out = append(out, fmt.Sprintf("%s/%s: %s", s.Path, r.Name, said))
			if id != "" {
				ids = append(ids, id)
			}
		}
	}
	if q.Route != "" && !named {
		out = append(out, "no rule "+q.Route)
	}
	if len(out) == 0 {
		out = append(out, "no rule matches "+ev.Short()+" "+ev.Subject)
	}
	return out, ids
}

func (d *Dispatcher) redispatchRoute(r *space.Route, ev cloudevent.Event, line []byte, q Request) (string, string) {
	sid := r.Space.ID
	switch {
	case r.Status == space.StatusOff:
		return "refused: the space's dispatcher is none (another tool dispatches it)", ""
	case r.Status == space.StatusDisabled:
		return "refused: the rule is disabled (enabled: false)", ""
	case r.Status == space.StatusUnavailable:
		return "refused: the rule is unavailable here (" + r.Reason + ")", ""
	case !r.Loaded():
		return "refused: the rule is " + r.Status, ""
	case d.Sup.Unended(sid, r.Name, ev.ID):
		// a run held for the rate (overflow: delay) goes now: the rate skipped, its queue still
		// applies (04, the inbox's delayed work)
		if id := d.Sup.ReleaseHeld(sid, r.Name, ev.ID, q.By); id != "" {
			return "run " + id + " released from hold (the rate skipped; it may still wait for the queue)", id
		}
		return "refused: it has a run for this event that has not ended", ""
	case d.Sup.Handled(sid, r.Name, ev.ID) && !q.Again:
		return "refused: it already handled this event (--again for another run)", ""
	}
	var dec Decision
	d.record(&dec, r, ev)
	rec := dec.Record
	rec.RedispatchBy = q.By
	if q.Note != "" {
		dec.Prompt += "\n\n---\n\nRedispatched by " + q.By + ", with a note:\n\n" + strings.TrimSpace(q.Note) + "\n"
	}
	if r.Job != nil && !validJob(rec.Job) {
		return fmt.Sprintf("refused: job.name renders to %q, not a job name", rec.Job), ""
	}
	detail := ""
	held, _ := d.Sup.Held(sid, r.Name)
	if d.Sup.Full(sid, r.Concurrency(), r.Queue()) {
		if held >= r.Hold {
			return fmt.Sprintf("refused: hold: %d full", r.Hold), ""
		}
		rec.Held = "queue"
		detail = fmt.Sprintf("%s's queue is full (queue: %d)", r.Space.Path, r.Queue())
	}
	if err := d.Sup.Submit(rec, line, dec.Prompt, detail); err != nil {
		return "not recorded: " + err.Error(), ""
	}
	if rec.Held != "" {
		return "submitted run " + rec.ID + ", held for the queue", rec.ID
	}
	return "submitted run " + rec.ID, rec.ID
}
