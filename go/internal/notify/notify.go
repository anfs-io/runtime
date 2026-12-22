// Package notify tells the person of the bus's events a space turns on (anfs-hgiui decisions 4, 8
// and 12): anfsd's durable consumer anfsd-notify, deliver new, explicit ack, on the subjects of
// the spaces' notify: rules (rules: - {on: <event type>, notify: person}). None is on by default:
// a space with no such rule is told of nothing. The delivery is the kernel's one notifier, `anfs notify`
// (terminal-notifier, osascript, notify-send or ANFS_NOTIFY_CMD; ANFS_NOTIFY=off its switch),
// run with a fixed argv, never through a shell.
//
// Several hosts, one bus (anfs-9i7j): the hub (or a host alone) delivers every host's events, its
// stream holding its leaves'; a leaf delivers none, so nothing is told twice. A rule matches
// another host's event as its own (the space is the same id on every host); the text names the
// host.
//
// The first event of a space opens a window (10 s); what is still unanswered at its end is one
// notification for the space ("anfs: merge kernel +3 (r-20261024-2)", or "anfs: 2 approvals
// waiting"; the message "anfs inbox"), so 04's auto (approval.requested then approval.given at
// once) gives none: an answer drops its request, which is logged. At most one a minute per space:
// what comes meanwhile is counted into the next. A message is acked once its notification was
// sent (or dropped), so a restart within the window delivers it again.
//
// notify.test (anfs bus test-notify) is always delivered, at once: it tries this path end to end,
// and its result is notify.json's test.
//
// $ANFSD_STATE_HOME/notify.json, which anfs bus status reads: {"state": "ok"|"off"|"unavailable"|
// "failing", "via", "since", "error", "day", "sent", "rules", "test": {"subject", "host",
// "status", "detail", "at"}} (sent: how many on day, this machine's date; rules: the notify: rules
// loaded; off's error says why: ANFS_NOTIFY=off, a leaf).
package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/nats-io/nats.go/jetstream"
)

// Consumer is the durable consumer's name.
const Consumer = "anfsd-notify"

// Test is anfs bus test-notify's event type, and its subject on the bus.
const (
	Test        = "notify.test"
	TestSubject = "anfs.*.anfs.notify.test"
	// Approvals is consumed while a rule tells of approval.requested: its answers drop what was
	// answered within the window
	Approvals = "anfs.*.anfs.approval.>"
)

// Defaults of the timing.
const (
	Window  = 10 * time.Second
	Every   = time.Minute
	Timeout = 15 * time.Second
)

// Sink is the notify sink.
type Sink struct {
	Anfs      string // the anfs command; "" is anfs on PATH
	StateFile string // $ANFSD_STATE_HOME/notify.json; "" writes none
	Logf      func(string, ...any)
	Window    time.Duration // 10 s
	Every     time.Duration // 1 min
	Timeout   time.Duration // anfs notify's run (15 s)
	Host      string        // this host's name (config.Host): the text names another host's
	Now       func() time.Time

	mu      sync.Mutex
	wmu     sync.Mutex // notify.json's writes
	rules   []*space.NotifyRule
	paths   map[string]string // space id -> path
	said    map[string]string // the warnings logged per space
	batches map[string]*batch
	last    map[string]time.Time // the last notification per space
	state   State
	reload  chan struct{}
}

// one event waiting in a space's batch
type item struct {
	id       string
	approval string // approval.requested's subject: an answer to it drops the item
	inbox    bool   // it waits in anfs inbox (an approval, a run.resolved outcome inbox)
	what     string
	msgs     []jetstream.Msg
}

type batch struct {
	items []*item
	timer *time.Timer
}

// TestResult is the last notify.test's.
type TestResult struct {
	Subject string `json:"subject"`
	Host    string `json:"host,omitempty"`
	Status  string `json:"status"` // sent, dropped, failed
	Detail  string `json:"detail,omitempty"`
	At      string `json:"at"`
}

// State is notify.json.
type State struct {
	State string      `json:"state"`
	Via   string      `json:"via,omitempty"`
	Since string      `json:"since,omitempty"`
	Error string      `json:"error,omitempty"`
	Day   string      `json:"day,omitempty"`
	Sent  int         `json:"sent"`
	Rules int         `json:"rules"`
	Test  *TestResult `json:"test,omitempty"`
}

func (s *Sink) init() {
	if s.paths == nil {
		s.paths, s.said, s.batches, s.last = map[string]string{}, map[string]string{}, map[string]*batch{}, map[string]time.Time{}
	}
}

func (s *Sink) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *Sink) logf(f string, a ...any) {
	if s.Logf != nil {
		s.Logf(f, a...)
	}
}

func dur(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

// Spaces is told the spaces after each load (the dispatcher's): their notify: rules, and the
// consumer's filters when they changed. A space's warnings about them are logged once.
func (s *Sink) Spaces(spaces []*space.Space) {
	s.mu.Lock()
	s.init()
	var rules []*space.NotifyRule
	paths := map[string]string{}
	for _, sp := range spaces {
		if sp.ID == "" || sp.Err != nil {
			continue
		}
		paths[sp.ID] = sp.Path
		rules = append(rules, sp.NotifyRules...)
		var ws []string
		for _, w := range sp.Warnings {
			if strings.Contains(w, "notif") {
				ws = append(ws, w)
			}
		}
		msg := strings.Join(ws, "; ")
		if msg != s.said[sp.ID] && msg != "" {
			s.logf("space %s: %s", sp.Path, msg)
		}
		s.said[sp.ID] = msg
	}
	s.rules, s.paths = rules, paths
	s.state.Rules = len(rules)
	ch := s.reload
	s.mu.Unlock()
	s.writeState()
	if ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// Filters are the consumer's subjects: notify.test, each rule's, and the approvals' answers
// while a rule tells of approval.requested (space.Subjects: none covering another).
func (s *Sink) Filters() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	all := []string{TestSubject}
	for _, r := range s.rules {
		all = append(all, r.FilterSubject())
		if ok, _ := path.Match(r.On.Type, "approval.requested"); ok {
			all = append(all, Approvals)
		}
	}
	return space.Subjects(all)
}

// Config is the consumer's configuration for the filters.
func Config(filters []string) jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable:        Consumer,
		Description:    "anfsd's notify sink: anfs notify for the events a space's rules: turn on (notify: person)",
		FilterSubjects: filters,
		DeliverPolicy:  jetstream.DeliverNewPolicy,
		AckPolicy:      jetstream.AckExplicitPolicy,
		// held until its space's notification: the window, then up to a minute of rate
		AckWait:       5 * time.Minute,
		MaxAckPending: 1000,
	}
}

func (s *Sink) spacePath(scope string) string {
	if scope == "machine" {
		return "machine"
	}
	return s.paths[scope]
}

// matches: some notify: rule tells of the event
func (s *Sink) matches(ev cloudevent.Event) bool {
	sp := s.spacePath(ev.Scope)
	for _, r := range s.rules {
		if r.Matches(ev, sp) {
			return true
		}
	}
	return false
}

// Handle is one message: notify.test at once; an answer drops its request from the batch; an
// event a rule tells of joins its space's batch (the first opens the window); anything else is
// acked at once.
func (s *Sink) Handle(m jetstream.Msg) {
	ev, err := cloudevent.Parse(m.Data())
	if err != nil {
		m.Term()
		return
	}
	short := ev.Short()
	if short == Test {
		s.test(ev)
		m.Ack()
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.init()
	b := s.batches[ev.Scope]
	if strings.HasPrefix(short, "approval.") && short != "approval.requested" {
		if b != nil {
			for i, it := range b.items {
				if it.approval != "" && it.approval == ev.Subject {
					for _, x := range it.msgs {
						x.Ack()
					}
					b.items = append(b.items[:i], b.items[i+1:]...)
					s.logf("notify: dropped %s: %s (%s within the window)", s.name(ev.Scope), it.what, short)
					break
				}
			}
		}
		m.Ack()
		return
	}
	// an approval to someone else (a reviewer role) is not the person's
	if !s.matches(ev) || (short == "approval.requested" && ev.Data["to"] != "person") {
		m.Ack()
		return
	}
	if b == nil {
		b = &batch{}
		s.batches[ev.Scope] = b
	}
	for _, it := range b.items {
		if it.id == ev.ID { // delivered again (AckWait)
			it.msgs = append(it.msgs, m)
			return
		}
	}
	it := &item{id: ev.ID, what: what(ev), msgs: []jetstream.Msg{m}}
	if ev.Foreign(s.Host) {
		it.what += " on " + ev.Host
	}
	if short == "approval.requested" {
		it.approval, it.inbox = ev.Subject, true
	}
	if short == "run.resolved" && ev.Data["outcome"] == "inbox" {
		it.inbox = true
	}
	b.items = append(b.items, it)
	if b.timer == nil {
		scope := ev.Scope
		b.timer = time.AfterFunc(dur(s.Window, Window), func() { s.flush(scope) })
	}
}

// name is a scope's for a person: its space's path, or the scope
func (s *Sink) name(scope string) string {
	if p := s.paths[scope]; p != "" {
		return p
	}
	return scope
}

// test delivers notify.test at once, and keeps its result
func (s *Sink) test(ev cloudevent.Event) {
	title, msg := "anfs: a test notification", "anfs bus test-notify: the bus reaches you here"
	if ev.Foreign(s.Host) {
		title, msg = "anfs: a test notification from "+ev.Host, "anfs bus test-notify on "+ev.Host+": its hub tells you"
	}
	st, detail := s.send("machine", title, msg)
	s.mu.Lock()
	s.state.Test = &TestResult{Subject: ev.Subject, Host: ev.Host, Status: st, Detail: detail, At: s.now().UTC().Format(time.RFC3339)}
	s.mu.Unlock()
	s.writeState()
}

// flush is a window's end: what is left is one notification, unless the space had one within
// Every, and then it waits for that minute's end with whatever else comes.
func (s *Sink) flush(scope string) {
	s.mu.Lock()
	b := s.batches[scope]
	if b == nil {
		s.mu.Unlock()
		return
	}
	if len(b.items) == 0 {
		delete(s.batches, scope)
		s.mu.Unlock()
		return
	}
	now := s.now()
	if next := s.last[scope].Add(dur(s.Every, Every)); now.Before(next) {
		b.timer = time.AfterFunc(next.Sub(now), func() { s.flush(scope) })
		s.mu.Unlock()
		return
	}
	delete(s.batches, scope)
	s.last[scope] = now
	name := s.name(scope)
	s.mu.Unlock()
	title, msg := text(name, b.items)
	s.send(scope, title, msg)
	for _, it := range b.items {
		for _, x := range it.msgs {
			x.Ack()
		}
	}
}

// what an event is, in a notification: an approval as anfs inbox ls's STEP and WHAT, else the
// short type and the subject
func what(ev cloudevent.Event) string {
	d := ev.Data
	if ev.Short() == "run.resolved" {
		// the report (or the run) and what came of it: "r-1 closed (not-a-bug)", "r-1
		// redispatched (verify failed)", "r-1 waits on you (needs-decision)"
		who := d["report"]
		if who == "" {
			who = "run " + ev.Subject
		}
		switch d["outcome"] {
		case "closed":
			return who + " closed (" + d["verdict"] + ")"
		case "redispatched":
			return who + " redispatched (verify failed)"
		case "inbox":
			why := d["verdict"]
			if strings.HasPrefix(d["detail"], "verify") {
				why = "verify failed"
			}
			return who + " waits on you (" + why + ")"
		}
		return strings.TrimSpace(who + " " + d["outcome"])
	}
	if ev.Short() != "approval.requested" {
		w := strings.TrimSpace(ev.Short() + " " + ev.Subject)
		if t := d["title"]; t != "" {
			w += ": " + t
		}
		return w
	}
	w := ""
	switch d["step"] {
	case space.StepMerge:
		commits := pairs(d["commits"])
		var rs []string
		for _, r := range strings.Split(d["repos"], ",") {
			if r != "" {
				rs = append(rs, r+" +"+commits[r])
			}
		}
		w = strings.Join(rs, ", ")
		if d["report"] != "" {
			w += " (" + d["report"] + ")"
		}
	case space.StepInstall:
		w = strings.ReplaceAll(d["packages"], ",", ", ")
	case space.StepPush:
		var rs []string
		for _, kv := range strings.Split(d["remote"], ",") {
			if k, v, ok := strings.Cut(kv, "="); ok {
				rs = append(rs, k+": "+v)
			}
		}
		w = strings.Join(rs, ", ")
	case space.StepPolicy:
		w = "approvals: " + d["now"]
	}
	return strings.TrimSpace(d["step"] + " " + w)
}

// a=1,b=2 as a map
func pairs(s string) map[string]string {
	m := map[string]string{}
	for _, kv := range strings.Split(s, ",") {
		if k, v, ok := strings.Cut(kv, "="); ok {
			m[k] = v
		}
	}
	return m
}

func text(name string, items []*item) (title, msg string) {
	approvals, inbox := 0, 0
	for _, it := range items {
		if it.approval != "" {
			approvals++
		}
		if it.inbox {
			inbox++
		}
	}
	msg = "anfs event ls"
	if inbox > 0 {
		msg = "anfs inbox"
	}
	switch {
	case len(items) == 1:
		title = name + ": " + items[0].what
	case approvals == len(items):
		title = name + ": " + strconv.Itoa(len(items)) + " approvals waiting"
	default:
		title = name + ": " + strconv.Itoa(len(items)) + " waiting"
	}
	return title, msg
}

// Argv is anfs notify's command line for a scope's title and message.
func (s *Sink) Argv(scope, title, msg string, dry bool) []string {
	bin := s.Anfs
	if bin == "" {
		bin = "anfs"
	}
	argv := []string{bin, "notify", "--json", "--from", "anfsd", "--group", "anfs-" + scope}
	if dry {
		argv = append(argv, "--dry-run")
	}
	return append(argv, "--", title, msg)
}

// result is anfs notify's: its --json item line (status sent, dropped, failed, would send; the
// detail its via or why), else its exit and stderr
type result struct {
	Status string `json:"status"`
	Detail string `json:"detail"`
	code   int
}

func (s *Sink) run(scope, title, msg string, dry bool) result {
	argv := s.Argv(scope, title, msg, dry)
	ctx, cancel := context.WithTimeout(context.Background(), dur(s.Timeout, Timeout))
	defer cancel()
	c := exec.CommandContext(ctx, argv[0], argv[1:]...)
	var out, errb bytes.Buffer
	c.Stdout, c.Stderr = &out, &errb
	err := c.Run()
	r := result{}
	for _, l := range strings.Split(out.String(), "\n") {
		var x result
		if strings.Contains(l, `"item"`) && json.Unmarshal([]byte(l), &x) == nil && x.Status != "" {
			r.Status, r.Detail = x.Status, x.Detail
		}
	}
	var ee *exec.ExitError
	switch {
	case errors.As(err, &ee):
		r.code = ee.ExitCode()
	case err != nil:
		r.code, r.Status, r.Detail = 69, "failed", "anfs notify: "+err.Error()
	}
	if r.Status == "" {
		m := strings.TrimSpace(errb.String())
		if i := strings.LastIndexByte(m, '\n'); i >= 0 {
			m = m[i+1:]
		}
		if m == "" {
			m = fmt.Sprintf("exit %d", r.code)
		}
		r.Status, r.Detail = "failed", "anfs notify: "+m
	}
	return r
}

// send runs anfs notify, logs what came of it and keeps the state; its status and detail
func (s *Sink) send(scope, title, msg string) (string, string) {
	r := s.run(scope, title, msg, false)
	switch r.Status {
	case "sent":
		s.logf("notify: sent via %s: %s", r.Detail, title)
		s.setState(State{State: "ok", Via: r.Detail}, true)
	case "dropped":
		s.logf("notify: dropped (%s): %s", r.Detail, title)
		s.setState(State{State: "off", Error: r.Detail}, false)
	default:
		s.logf("notify: failed (%s): %s", r.Detail, title)
		st := "failing"
		if r.code == 69 {
			st = "unavailable"
		}
		s.setState(State{State: st, Error: r.Detail}, false)
	}
	return r.Status, r.Detail
}

// Probe is the state at start: anfs notify -n, the notifier there would be (nothing is sent).
func (s *Sink) Probe() {
	r := s.run("machine", "probe", "probe", true)
	switch {
	case r.Status == "would send":
		s.setState(State{State: "ok", Via: r.Detail}, false)
	case r.Status == "dropped":
		s.setState(State{State: "off", Error: r.Detail}, false)
	case r.code == 69:
		s.setState(State{State: "unavailable", Error: r.Detail}, false)
	default:
		s.setState(State{State: "failing", Error: r.Detail}, false)
	}
}

// Off records that this host's anfsd notifies nothing, and why (a leaf: its hub does).
func (s *Sink) Off(why string) { s.setState(State{State: "off", Error: why}, false) }

func (s *Sink) setState(st State, sent bool) {
	s.mu.Lock()
	now := s.now()
	day := now.Local().Format("2006-01-02")
	prev := s.state
	st.Day, st.Sent, st.Rules, st.Test = day, 0, prev.Rules, prev.Test
	if prev.Day == day {
		st.Sent = prev.Sent
	}
	if sent {
		st.Sent++
	}
	st.Since = prev.Since
	if st.State != prev.State || st.Via != prev.Via || st.Error != prev.Error {
		st.Since = now.UTC().Format(time.RFC3339)
		switch st.State {
		case "ok":
			s.logf("notify: %s (anfs notify)", st.Via)
		default:
			s.logf("notify: %s (%s)", st.State, st.Error)
		}
	}
	s.state = st
	s.mu.Unlock()
	s.writeState()
}

func (s *Sink) writeState() {
	if s.StateFile == "" {
		return
	}
	s.mu.Lock()
	b, _ := json.Marshal(s.state)
	empty := s.state.State == ""
	s.mu.Unlock()
	if empty {
		return
	}
	s.wmu.Lock()
	defer s.wmu.Unlock()
	if err := os.MkdirAll(filepath.Dir(s.StateFile), 0o700); err != nil {
		return
	}
	tmp := s.StateFile + ".tmp"
	if err := os.WriteFile(tmp, append(b, '\n'), 0o600); err == nil {
		os.Rename(tmp, s.StateFile)
	}
}

// Consuming is what Run needs of the bus.
type Consuming interface {
	Consume(ctx context.Context, cfg jetstream.ConsumerConfig, h func(jetstream.Msg)) error
	UpdateConsumer(ctx context.Context, cfg jetstream.ConsumerConfig) error
}

// Run probes the notifier and consumes until ctx is done; the filters follow Spaces.
func (s *Sink) Run(ctx context.Context, b Consuming) error {
	s.mu.Lock()
	s.init()
	s.reload = make(chan struct{}, 1)
	ch := s.reload
	s.mu.Unlock()
	s.Probe()
	filters := s.Filters()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-ch:
			}
			nf := s.Filters()
			if strings.Join(nf, " ") == strings.Join(filters, " ") {
				continue
			}
			if err := b.UpdateConsumer(ctx, Config(nf)); err != nil {
				s.logf("consumer %s: filters not updated: %v", Consumer, err)
				continue
			}
			filters = nf
			s.logf("consumer %s: filters %s", Consumer, strings.Join(nf, " "))
		}
	}()
	err := b.Consume(ctx, Config(filters), s.Handle)
	s.mu.Lock()
	for _, bt := range s.batches {
		if bt.timer != nil {
			bt.timer.Stop()
		}
	}
	s.mu.Unlock()
	return err
}
