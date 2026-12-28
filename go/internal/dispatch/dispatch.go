// Package dispatch is anfsd's dispatcher: the rules of every installed space (internal/space),
// the durable consumer anfsd-dispatch on the stream ANFS (its filters each rule's
// anfs.<space id>.<type prefix>; the globs matched here), and for each event a rule matches, the
// guards and then a run submitted to the supervisor. The guards, in order: an invalid job name,
// stale and loop (terminal: run.rejected), then rate and queue: under the rule's overflow: delay
// (the default) the run is held (submitted, held rate|queue) while the rule holds fewer than its
// hold:, else run.rejected; a rule that holds runs holds every new one too, so a later event
// never overtakes an earlier one (02d). One record per rule and event id: a redelivery finds it
// and is acked. The message is acked only once the record is written.
//
// agm session create --event (02d) asks for a run of an event after all with a key on the bus
// (anfs-1e99h Q7: session.create.<host>.<id>): read at start, after each reload and when such a
// key changes (AskRedispatch), it submits a run skipping stale, rate and loop.
//
// The rules are read at start, on SIGHUP (anfs bus reload), when a projection they come from
// changes on the bus (anfsd run asks: AskReload) and on a source.updated event, which is also
// handed to SourceUpdated (anfsd's post-merge suite).
package dispatch

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/anfs-io/runtime/go/internal/supervise"
	"github.com/nats-io/nats.go/jetstream"
)

// Consumer is the durable consumer's name.
const Consumer = "anfsd-dispatch"

// SourceUpdated is always in the filter: a source that moved may bring new rules.
const SourceUpdated = "anfs.machine.anfs.source.updated"

// Submitter is what the dispatcher needs of the supervisor.
type Submitter interface {
	Seen(spaceID, rule, eventID string) bool
	Handled(spaceID, rule, eventID string) bool
	Unended(spaceID, rule, eventID string) bool
	Held(spaceID, rule string) (int, string)
	Starts(spaceID, rule string, since time.Time) int
	IsRunOf(spaceID, rule, actor string) bool
	Full(spaceID string, concurrency, queue int) bool
	SetConcurrency(spaceID string, n int)
	Submit(r *supervise.Record, eventLine []byte, prompt, detail string) error
	Reject(r *supervise.Record, eventLine []byte, reason, detail string) error
	CancelUnstarted(spaceID, by string) int
	ReleaseHeld(spaceID, rule, eventID, by string) string
}

// Dispatcher matches events to rules. Fill the fields, Reload, then Handle each event (Run does
// it from the consumer).
type Dispatcher struct {
	Sup  Submitter
	Load func(ctx context.Context) ([]*space.Space, error)
	Logf func(string, ...any)
	Now  func() time.Time
	// Requests are agm session create --event's requests not answered yet, oldest first (the bus's
	// session.create keys); nil: none are read
	Requests func() []RawRequest
	// Answer is told what a request led to: a line per rule, the runs submitted (anfsd answers it
	// in its own bucket)
	Answer func(key string, said, runs []string)
	// Loaded is told the spaces after each load (04: the lander compares their anfsd.approvals with
	// the policy in force); nil in anfsd match
	Loaded func([]*space.Space)
	// SourceUpdated is told each source.updated (the post-merge suite); nil: nothing
	SourceUpdated func(ev cloudevent.Event)
	// Host is this host's name (config.Host): an event another host wrote (its host extension,
	// spec 0.50.0, names another), which a hub's stream holds once it sources that host's, starts
	// nothing here: the rule runs on the host that wrote it, where its record and checkouts are
	Host string

	rmu     sync.Mutex      // one Redispatch at a time
	handled map[string]bool // the requests handled (their answer may not be read back yet)
	redo    chan struct{}

	mu     sync.Mutex
	spaces []*space.Space
	rules  []*space.Route // loaded
	paths  map[string]string
	reload chan struct{}
}

func (d *Dispatcher) now() time.Time {
	if d.Now != nil {
		return d.Now()
	}
	return time.Now()
}

func (d *Dispatcher) logf(f string, a ...any) {
	if d.Logf != nil {
		d.Logf(f, a...)
	}
}

// Reload reads the rules again; one log line per invalid rule and a count.
func (d *Dispatcher) Reload(ctx context.Context) error {
	spaces, err := d.Load(ctx)
	if err != nil && !errors.Is(err, space.ErrSpacesMissing) {
		d.logf("rules not read: %v (the last ones stay)", err)
		return err
	}
	if err != nil {
		// wsm's projection is missing (anfs-1e99h Q13): no space loads, the last ones neither
		d.logf("no space loaded: %v", err)
		spaces = nil
	}
	var loaded []*space.Route
	paths := map[string]string{}
	invalid, disabled, off, unavailable, missing := 0, 0, 0, 0, 0
	for _, s := range spaces {
		if s.ID != "" {
			paths[s.ID] = s.Path
		}
		if s.Dispatcher == space.DispatcherNone && s.ID != "" {
			// another tool dispatches it: what is queued or held of it ends; working runs go on
			if n := d.Sup.CancelUnstarted(s.ID, "dispatcher:none"); n > 0 {
				d.logf("space %s: anfsd.dispatcher: none, %d runs not started canceled", s.Path, n)
			}
		}
		for _, w := range s.Warnings {
			d.logf("space %s: %s", s.Path, w)
		}
		for _, r := range s.Routes {
			switch {
			case r.Loaded():
				loaded = append(loaded, r)
				for _, w := range r.Warnings {
					d.logf("rule %s/%s: %s", s.Path, r.Name, w)
				}
			case r.Status == space.StatusDisabled:
				disabled++
			case r.Status == space.StatusOff:
				off++
			case r.Status == space.StatusUnavailable:
				unavailable++
				d.logf("rule %s/%s unavailable here, not loaded: %s", s.Path, r.Name, r.Reason)
			case r.Status == space.StatusMissing:
				// agm's projection of the space is not on the bus: none of its routes loads
				missing++
				d.logf("space %s: no route loaded: %s", s.Path, r.Reason)
			default:
				invalid++
				d.logf("rule %s/%s invalid, not loaded: %s", s.Path, r.Name, r.Reason)
			}
		}
		// the space's coordinator's runs: one pool per space
		if c := s.Coordinator; c != nil && s.ID != "" {
			d.Sup.SetConcurrency(s.ID, c.Concurrency)
		}
	}
	d.mu.Lock()
	d.spaces, d.rules, d.paths = spaces, loaded, paths
	d.mu.Unlock()
	miss := ""
	if missing > 0 {
		miss = fmt.Sprintf(", %d spaces' projections missing", missing)
	}
	d.logf("rules: %d loaded, %d disabled, %d off (anfsd.dispatcher: none), %d unavailable, %d invalid%s, from %d spaces", len(loaded), disabled, off, unavailable, invalid, miss, len(spaces))
	if d.Loaded != nil {
		d.Loaded(spaces)
	}
	return nil
}

// Rules are the loaded rules.
func (d *Dispatcher) Routes() []*space.Route {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]*space.Route(nil), d.rules...)
}

// Filters are the consumer's filter subjects: each rule's, and source.updated; one covered by
// another is left out, and filters that overlap otherwise become anfs.> (NATS refuses them).
func (d *Dispatcher) Filters() []string { return Filters(d.Routes()) }

// Filters (see Dispatcher.Filters).
func Filters(rules []*space.Route) []string {
	set := map[string]bool{SourceUpdated: true}
	for _, r := range rules {
		set[r.FilterSubject()] = true
	}
	all := make([]string, 0, len(set))
	for s := range set {
		all = append(all, s)
	}
	return space.Subjects(all)
}

// Decision is what one rule does with one event (Handle, and anfsd match without starting).
type Decision struct {
	Route   *space.Route
	Match   bool
	Action  string // submitted, held, rejected, duplicate, disabled (match only)
	Reason  string // a rejection's, or why it is held (rate, queue)
	Detail  string
	Record  *supervise.Record
	Prompt  string // the rule's prompt, rendered (anfsd adds the footer when it starts)
	Matched string // why it did not match (match only)
}

// SpacePath is the path of a space id, from the spaces loaded.
func (d *Dispatcher) SpacePath(id string) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if id == "machine" {
		return "machine"
	}
	return d.paths[id]
}

// Handle acts on one event's line: for each loaded rule that matches, a run is submitted or
// rejected (or it is a redelivery). A line that is not an event is an error (the caller acks it
// and logs it: it will never be one).
func (d *Dispatcher) Handle(line []byte) ([]Decision, error) {
	ev, err := cloudevent.Parse(line)
	if err != nil {
		return nil, err
	}
	if ev.Foreign(d.Host) {
		return nil, nil
	}
	if ev.NatsSubject() == SourceUpdated {
		d.askReload()
		if d.SourceUpdated != nil {
			d.SourceUpdated(ev)
		}
	}
	var out []Decision
	for _, r := range d.Routes() {
		dec := d.Decide(r, ev, line, false)
		if !dec.Match || dec.Action == "duplicate" {
			continue
		}
		var err error
		if dec.Action == "rejected" {
			err = d.Sup.Reject(dec.Record, line, dec.Reason, dec.Detail)
		} else {
			err = d.Sup.Submit(dec.Record, line, dec.Prompt, dec.Detail)
		}
		if err != nil {
			return out, fmt.Errorf("rule %s: recording the run: %w", r.Key(), err)
		}
		d.logf("event %s %s: rule %s/%s %s run %s%s", ev.Short(), ev.Subject, r.Space.Path, r.Name, dec.Action, dec.Record.ID,
			map[bool]string{true: " (" + dec.Reason + ")", false: ""}[dec.Reason != ""])
		out = append(out, dec)
	}
	return out, nil
}

// Decide is what a rule would do with an event, without recording anything. dry also decides for
// a rule that is not loaded (disabled), for anfsd match.
func (d *Dispatcher) Decide(r *space.Route, ev cloudevent.Event, line []byte, dry bool) Decision {
	dec := Decision{Route: r}
	if !r.Matches(ev, d.SpacePath(ev.Scope)) {
		dec.Matched = whyNot(r, ev, d.SpacePath(ev.Scope))
		return dec
	}
	dec.Match = true
	sid := r.Space.ID
	if d.Sup.Seen(sid, r.Name, ev.ID) {
		dec.Action = "duplicate"
		return dec
	}
	d.record(&dec, r, ev)
	rec := dec.Record
	reject := func(reason, detail string) Decision {
		dec.Action, dec.Reason, dec.Detail = "rejected", reason, detail
		return dec
	}
	if r.Job != nil && !validJob(rec.Job) {
		return reject("invalid", fmt.Sprintf("job.name renders to %q, not a job name", rec.Job))
	}
	if t, err := time.Parse(time.RFC3339, ev.Time); err == nil && d.now().Sub(t) > r.Stale {
		return reject("stale", fmt.Sprintf("the event is %s old (stale: %s)", d.now().Sub(t).Round(time.Second), r.Stale))
	}
	// loop: the run anfsd stamped on the line (actorrun, 02d) when there is one; a run cannot slip
	// past it by claiming another actor. Before rate and queue: a loop is never held
	who := ev.Actor
	if len(ev.ActorRun) >= 8 {
		who = "run:" + ev.ActorRun[len(ev.ActorRun)-8:]
	}
	if d.Sup.IsRunOf(sid, r.Name, who) {
		return reject("loop", fmt.Sprintf("the event is from %s, a run of this rule", ev.Actor))
	}
	held, heldWhy := d.Sup.Held(sid, r.Name)
	why, detail := "", ""
	switch n := d.Sup.Starts(sid, r.Name, d.now().Add(-r.Rate.Window)); {
	case n >= r.Rate.N:
		why, detail = "rate", fmt.Sprintf("%d runs in the last %s (rate: %s)", n, r.Rate.Window, r.Rate)
	case d.Sup.Full(sid, r.Concurrency(), r.Queue()):
		why, detail = "queue", fmt.Sprintf("%s's queue is full (queue: %d)", r.Space.Path, r.Queue())
	case held > 0:
		why, detail = heldWhy, fmt.Sprintf("%d runs of this rule held before it (first in, first out)", held)
	}
	if why != "" {
		if r.Overflow == space.OverflowReject {
			return reject(why, detail)
		}
		if held >= r.Hold {
			return reject(why, fmt.Sprintf("hold: %d full (%s)", r.Hold, detail))
		}
		dec.Action, dec.Reason, dec.Detail = "held", why, detail
		rec.Held = why
		if dry && !r.Loaded() {
			dec.Action = r.Status // disabled, unavailable
		}
		return dec
	}
	dec.Action = "submitted"
	if dry && !r.Loaded() {
		dec.Action = r.Status
	}
	return dec
}

// record is the run a rule would start for an event, and its rendered prompt
func (d *Dispatcher) record(dec *Decision, r *space.Route, ev cloudevent.Event) {
	sid := r.Space.ID
	id := supervise.NewID()
	vars := space.Vars{Event: ev, Space: r.Space.Path, Run: id}
	rec := &supervise.Record{
		ID: id, Route: r.Name, Space: r.Space.Path, SpaceID: sid, SpaceDir: r.Space.Dir,
		Event: ev.ID, EventType: ev.Short(), Subject: ev.Subject, Actor: ev.Actor,
		Harness: r.Harness, Model: r.Model, BudgetUSD: r.BudgetUSD,
		Args: r.Args, Tools: r.Tools, DisallowedTools: r.DisallowedTools, Concurrency: r.Concurrency(), Timeout: r.Timeout.String(), Retries: r.Retries,
		Queue: r.Queue(), RateN: r.Rate.N, RateWindow: r.Rate.Window.String(), Stale: r.Stale.String(), EventTime: ev.Time,
		TraceParent: ev.TraceParent, TraceState: ev.TraceState,
	}
	for _, a := range r.Space.Access {
		if a.Mode == "write" {
			rec.Write = append(rec.Write, a.Path)
		} else {
			rec.Read = append(rec.Read, a.Path)
		}
	}
	if r.Job != nil {
		rec.Job = space.JobName(r.Job.Name, vars)
		rec.Repos = r.Job.Repos
		vars.Job = rec.Job
	}
	if len(r.Land) > 0 {
		rec.Land, rec.Verify = append([]string(nil), r.Land...), space.RenderArgv(r.Verify, vars)
	}
	dec.Record = rec
	dec.Prompt = space.Render(r.Prompt, vars)
}

func whyNot(r *space.Route, ev cloudevent.Event, spacePath string) string {
	if !space.SpecMatches(r.On.Space, r.Space, ev.Scope, spacePath) {
		want := r.On.Space
		if want == "" {
			want = r.Space.Path + " (its own)"
		}
		return "space: the event is " + map[bool]string{true: spacePath, false: ev.Scope}[spacePath != ""] + ", the rule takes " + want
	}
	probe := *r
	probe.On.Subject, probe.On.Data = "", nil
	if !probe.Matches(ev, spacePath) {
		return "type: " + ev.Short() + " is not " + r.On.Type
	}
	probe.On.Subject = r.On.Subject
	if !probe.Matches(ev, spacePath) {
		return "subject: " + ev.Subject + " is not " + r.On.Subject
	}
	keys := make([]string, 0, len(r.On.Data))
	for k := range r.On.Data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v, ok := ev.Data[k]
		if !ok {
			return "data." + k + ": the event has none"
		}
		probe.On.Data = map[string]string{k: r.On.Data[k]}
		if !probe.Matches(ev, spacePath) {
			return "data." + k + ": " + v + " is not " + r.On.Data[k]
		}
	}
	return ""
}

// a job name agm job takes: a branch name with no /, not main
func validJob(n string) bool {
	if n == "" || n == "main" || n == "master" || strings.HasPrefix(n, "-") || strings.HasSuffix(n, "-") && strings.Trim(n, "-") == "" {
		return false
	}
	return !strings.ContainsAny(n, "/ ~^:?*[\\") && !strings.Contains(n, "..") && len(n) <= 100
}

// askReload: a reload asked before Run starts waits for it (the bus's state read at the start)
func (d *Dispatcher) askReload() {
	d.mu.Lock()
	if d.reload == nil {
		d.reload = make(chan struct{}, 1)
	}
	ch := d.reload
	d.mu.Unlock()
	select {
	case ch <- struct{}{}:
	default:
	}
}

// AskReload is SIGHUP's: the rules are read again by Run's goroutine.
func (d *Dispatcher) AskReload() { d.askReload() }

// AskRedispatch has Run's goroutine handle the requests (a session.create key changed).
func (d *Dispatcher) AskRedispatch() {
	d.mu.Lock()
	if d.redo == nil {
		d.redo = make(chan struct{}, 1)
	}
	ch := d.redo
	d.mu.Unlock()
	select {
	case ch <- struct{}{}:
	default:
	}
}

// Consuming is what Run needs of the bus.
type Consuming interface {
	Consume(ctx context.Context, cfg jetstream.ConsumerConfig, h func(jetstream.Msg)) error
	UpdateConsumer(ctx context.Context, cfg jetstream.ConsumerConfig) error
}

// Config is the consumer's configuration for the filters.
func Config(filters []string) jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable:        Consumer,
		Description:    "anfsd's dispatcher: the events dispatch rules act on",
		FilterSubjects: filters,
		DeliverPolicy:  jetstream.DeliverNewPolicy,
		AckPolicy:      jetstream.AckExplicitPolicy,
		AckWait:        time.Minute,
		MaxAckPending:  64,
	}
}

// Run consumes until ctx is done; the rules are read again on AskReload and on source.updated
// (then the consumer's filters are updated). Reload before Run.
func (d *Dispatcher) Run(ctx context.Context, b Consuming) error {
	d.mu.Lock()
	if d.reload == nil {
		d.reload = make(chan struct{}, 1)
	}
	ch := d.reload
	if d.redo == nil {
		d.redo = make(chan struct{}, 1)
	}
	redo := d.redo
	d.mu.Unlock()
	filters := d.Filters()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-redo:
				d.Redispatch()
				continue
			case <-ch:
			}
			if d.Reload(ctx) != nil {
				continue
			}
			d.Redispatch()
			nf := d.Filters()
			if strings.Join(nf, " ") == strings.Join(filters, " ") {
				continue
			}
			if err := b.UpdateConsumer(ctx, Config(nf)); err != nil {
				d.logf("consumer %s: filters not updated: %v", Consumer, err)
				continue
			}
			filters = nf
			d.logf("consumer %s: filters %s", Consumer, strings.Join(nf, " "))
		}
	}()
	d.logf("consumer %s: filters %s", Consumer, strings.Join(filters, " "))
	return b.Consume(ctx, Config(filters), func(m jetstream.Msg) {
		if _, err := d.Handle(m.Data()); err != nil {
			if strings.HasPrefix(err.Error(), "rule ") {
				// the record could not be written: let NATS deliver it again
				d.logf("%s: %v (redelivered)", m.Subject(), err)
				m.NakWithDelay(30 * time.Second)
				return
			}
			d.logf("%s: not an event: %v", m.Subject(), err)
		}
		m.Ack()
	})
}
